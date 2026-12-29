package gq.luma.bot.services;

import gq.luma.bot.Luma;
import okhttp3.Request;
import okhttp3.Response;
import okhttp3.ResponseBody;
import org.javacord.api.entity.channel.ServerTextChannel;
import org.javacord.api.entity.message.Message;
import org.javacord.api.entity.message.Reaction;
import org.javacord.api.entity.message.WebhookMessageBuilder;
import org.javacord.api.entity.message.embed.Embed;
import org.javacord.api.entity.message.embed.EmbedBuilder;
import org.javacord.api.entity.message.mention.AllowedMentionsBuilder;
import org.javacord.api.entity.server.Server;
import org.javacord.api.entity.webhook.IncomingWebhook;
import org.javacord.api.entity.webhook.Webhook;
import org.javacord.api.event.message.reaction.SingleReactionEvent;
import org.javacord.core.DiscordApiImpl;
import org.javacord.core.entity.message.MessageImpl;
import org.javacord.core.util.rest.RestEndpoint;
import org.javacord.core.util.rest.RestMethod;
import org.javacord.core.util.rest.RestRequest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.awt.*;
import java.io.IOException;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

public class PinsService implements Service {
    private static final Logger logger = LoggerFactory.getLogger(PinsService.class);
    private final Set<Long> pinningMessages = ConcurrentHashMap.newKeySet();
    private final ConcurrentHashMap<Long, Integer> activeFetches = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Long, Long> unsavedPinNotifications = new ConcurrentHashMap<>();

    @Override
    public void startService() {
        Bot.api.addReactionAddListener(event -> {
            if (event.getServer().isEmpty()) {
                return;
            }
            Server server = event.getServer().get();

            // Ignore messages in any channels on the blacklist

            if (Luma.database.isChannelPinBlacklisted(server.getId(), event.getChannel().getId())) {
                return;
            }

            // Check if the emoji matches the server's pin emoji (if it exists)
            if (Luma.database.ifServerPinEmojiMatches(server, event.getEmoji())) {
                // Check if the message has already been pinned
                if(Luma.database.isPinnedMessageNotified(event.getMessageId())) {
                    unsavedPinNotifications.remove(event.getMessageId());
                    logger.debug("Pin reaction added to already pinned message {}; updating count.", event.getMessageId());
                    // Update its pin count
                    updateMessagePinCount(event, server);
                } else {
                    long messageId = event.getMessageId();
                    CompletableFuture<Message> fetch = requestFreshMessage(event);
                    activeFetches.merge(messageId, 1, Integer::sum);
                    fetch.thenAccept(pinnedMessage -> {
                        Optional<Reaction> pinReaction = pinnedMessage.getReactionByEmoji(event.getEmoji());
                        if (pinReaction.isEmpty()) {
                            logger.debug("Pin reaction on message {} was gone by the time the message was fetched.",
                                    event.getMessageId());
                            return;
                        }
                        Reaction reaction = pinReaction.get();
                        int threshold = Luma.database.getServerPinThreshold(server).orElse(Integer.MAX_VALUE);
                        // Check if it needs to be pinned
                        if (reaction.getCount() < threshold) {
                            logger.debug("Message {} has {}/{} pin reactions.", event.getMessageId(),
                                    reaction.getCount(), threshold);
                            return;
                        }
                        Optional<ServerTextChannel> pinsChannel = Luma.database.getServerPinChannel(server);
                        if (pinsChannel.isEmpty()) {
                            logger.warn("Message {} reached the pin threshold in server {} but no pins channel is set.",
                                    event.getMessageId(), server.getId());
                            return;
                        }
                        logger.info("Message {} reached {}/{} pin reactions in server {}.", event.getMessageId(),
                                reaction.getCount(), threshold, server.getId());
                        pinMessageIfNeeded(pinnedMessage, reaction, pinsChannel.get());
                    }).whenComplete((ignored, exception) -> {
                        activeFetches.computeIfPresent(messageId, (id, count) -> count == 1 ? null : count - 1);
                        if (exception != null) {
                            logger.error("Could not process pin reaction for message {}.", messageId, exception);
                        }
                    });
                }
            }
        });

        Bot.api.addReactionRemoveListener(event -> {
            if (event.getServer().isEmpty()) {
                return;
            }
            Server server = event.getServer().get();

            // Check if the emoji matches the server's pin emoji (if it exists)
            if (Luma.database.ifServerPinEmojiMatches(server, event.getEmoji())) {
                // Check if the message is pinned
                if(Luma.database.isPinnedMessageNotified(event.getMessageId())) {
                    // Update its pin count
                    updateMessagePinCount(event, server);
                }
            }
        });

        Bot.api.addMessageDeleteListener(event -> {
            // Invalidate delayed fetches before discarding the duplicate-post guard.
            activeFetches.remove(event.getMessageId());
            unsavedPinNotifications.remove(event.getMessageId());
        });

        Bot.api.addMessageEditListener(event -> {
            // TODO: Reflect edited messages in pins
        });
    }

    CompletableFuture<Message> requestFreshMessage(SingleReactionEvent event) {
        return new RestRequest<Message>(Bot.api, RestMethod.GET, RestEndpoint.MESSAGE)
                .setUrlParameters(Long.toUnsignedString(event.getChannel().getId()),
                        Long.toUnsignedString(event.getMessageId()))
                .execute(result -> new MessageImpl((DiscordApiImpl) Bot.api,
                        event.getChannel(), result.getJsonBody()));
    }

    private void pinMessageIfNeeded(Message message, Reaction reaction, ServerTextChannel pinsChannel) {
        long messageId = message.getId();
        if (!pinningMessages.add(messageId)) {
            logger.info("Message {} is already being pinned; skipping duplicate pin.", messageId);
            return;
        }
        try {
            // Another reaction may have finished pinning while this message was being fetched.
            if (Luma.database.isPinnedMessageNotified(messageId)) {
                unsavedPinNotifications.remove(messageId);
                logger.info("Message {} was pinned by an earlier reaction; skipping duplicate pin.", messageId);
                return;
            }
            Long notificationId = unsavedPinNotifications.get(messageId);
            if (notificationId == null) {
                if (!activeFetches.containsKey(messageId)) {
                    return;
                }
                notificationId = sendPinNotification(message, reaction, pinsChannel).getId();
                logger.info("Posted pin {} for message {} in channel {}.", notificationId, messageId, pinsChannel.getId());
                // If recording the successful send fails, retry the record without sending again.
                unsavedPinNotifications.put(messageId, notificationId);
                if (!activeFetches.containsKey(messageId)) {
                    unsavedPinNotifications.remove(messageId, notificationId);
                    return;
                }
            } else {
                logger.info("Retrying save of pin {} for message {} without posting again.", notificationId, messageId);
            }
            try {
                Luma.database.createPinNotification(messageId, notificationId);
            } catch (RuntimeException exception) {
                logger.warn("Pin {} for message {} was posted but could not be saved; will retry on the next pin.",
                        notificationId, messageId);
                throw exception;
            }
            unsavedPinNotifications.remove(messageId);
            logger.info("Saved pin {} for message {}.", notificationId, messageId);
        } finally {
            pinningMessages.remove(messageId);
        }
        retryUnsavedPinNotifications();
    }

    int pendingPinCount() {
        return unsavedPinNotifications.size();
    }

    private void retryUnsavedPinNotifications() {
        unsavedPinNotifications.forEach((messageId, notificationId) -> {
            // A concurrent reaction may already be retrying this record.
            if (!pinningMessages.add(messageId)) {
                return;
            }
            try {
                if (!notificationId.equals(unsavedPinNotifications.get(messageId))) {
                    return;
                }
                // A failed write may have committed before the connection was lost.
                if (!Luma.database.isPinnedMessageNotified(messageId)) {
                    Luma.database.createPinNotification(messageId, notificationId);
                }
                unsavedPinNotifications.remove(messageId, notificationId);
            } catch (RuntimeException exception) {
                logger.warn("Could not save pending pin {} for message {}.", notificationId, messageId, exception);
            } finally {
                pinningMessages.remove(messageId);
            }
        });
    }

    Message sendPinNotification(Message pinnedMessage, Reaction reaction, ServerTextChannel pinsChannel) {
        IncomingWebhook pinWebhook = pinsChannel.getWebhooks().join().stream()
                .filter(Webhook::isIncomingWebhook)
                .filter(webhook -> webhook.getName().map(name -> name.contains("Luma")).orElse(false))
                .map(Webhook::asIncomingWebhook)
                .findAny().orElseGet(() -> this.createPinWebhook(pinsChannel))
                .orElseThrow(AssertionError::new);

        // Preserve the original filename instead of deriving one from the signed URL.
        WebhookMessageBuilder builder = new WebhookMessageBuilder();

        builder.setDisplayAuthor(pinnedMessage.getAuthor());
        builder.setDisplayAvatar(pinnedMessage.getAuthor().getAvatar());
        builder.setDisplayName(pinnedMessage.getAuthor().getDisplayName());
        String content = pinnedMessage.getContent() == null ? "" : pinnedMessage.getContent();
        boolean hasGifAttachment = pinnedMessage.getAttachments().stream()
                .anyMatch(attachment -> attachment.getFileName().toLowerCase(Locale.ROOT).endsWith(".gif"));
        for (Embed embed : pinnedMessage.getEmbeds()) {
            boolean directGifImage = "image".equals(embed.getType()) &&
                    (hasGifAttachment || embed.getUrl().map(url -> url.getPath()
                            .toLowerCase(Locale.ROOT).endsWith(".gif")).orElse(false));
            if ("gifv".equals(embed.getType()) || directGifImage) {
                if (hasGifAttachment) {
                    // The original GIF is copied from the attachment below.
                    continue;
                }
                if (attachGifMedia(builder, embed, pinnedMessage.getId())) {
                    String embedUrl = embed.getUrl().map(URL::toString).orElse("");
                    if (!embedUrl.isEmpty()) {
                        content = content.replace(embedUrl, "").trim();
                    }
                    continue;
                }
            }
            builder.addEmbed(embed.toBuilder());
        }
        builder.setContent(content);
        pinnedMessage.getAttachments().forEach(attachment -> builder.addAttachment(
                attachment.asByteArray().join(),
                attachment.getFileName(),
                attachment.getDescription().orElse(null)));

        return builder
                .addEmbed(new EmbedBuilder()
                        .setColor(Color.RED)
                        .setDescription(reaction.getEmoji().getMentionTag() + " " + reaction.getCount() + " - [Jump!](" + pinnedMessage.getLink().toString() + ")"))
                .setAllowedMentions(new AllowedMentionsBuilder()
                        .setMentionEveryoneAndHere(false)
                        .setMentionRoles(false)
                        .setMentionUsers(false).build())
                .send(pinWebhook).join();
    }

    private boolean attachGifMedia(WebhookMessageBuilder builder, Embed embed, long messageId) {
        URL gifUrl = embed.getThumbnail().map(thumbnail -> thumbnail.getUrl())
                .filter(url -> url.getPath().toLowerCase(Locale.ROOT).endsWith(".gif"))
                .orElseGet(() -> embed.getUrl().filter(url -> url.getPath()
                        .toLowerCase(Locale.ROOT).endsWith(".gif")).orElse(null));
        if (gifUrl != null) {
            return attachGifUrl(builder, gifUrl, messageId);
        }
        return embed.getVideo().map(video -> attachGifvVideo(builder, video.getUrl(), messageId)).orElse(false);
    }

    private boolean attachGifUrl(WebhookMessageBuilder builder, URL url, long messageId) {
        Request request = new Request.Builder().url(url.toString()).build();
        try (Response response = Luma.okHttpClient.newCall(request).execute()) {
            ResponseBody body = response.body();
            if (!response.isSuccessful() || body == null) {
                logger.warn("Could not download GIF for message {}: HTTP {}.", messageId, response.code());
                return false;
            }
            byte[] bytes = body.bytes();
            if (bytes.length < 6 || bytes[0] != 'G' || bytes[1] != 'I' || bytes[2] != 'F') {
                logger.warn("GIF URL for message {} did not return a GIF.", messageId);
                return false;
            }
            builder.addAttachment(bytes, "gif-" + messageId + ".gif");
            return true;
        } catch (IOException exception) {
            logger.warn("Could not download GIF for message {}.", messageId, exception);
            return false;
        }
    }

    private boolean attachGifvVideo(WebhookMessageBuilder builder, URL videoUrl, long messageId) {
        Path source = null;
        Path gif = null;
        try {
            source = Files.createTempFile("luma-gifv-", ".mp4");
            gif = Files.createTempFile("luma-gifv-", ".gif");
            Request request = new Request.Builder().url(videoUrl.toString()).build();
            try (Response response = Luma.okHttpClient.newCall(request).execute()) {
                ResponseBody body = response.body();
                if (!response.isSuccessful() || body == null) {
                    logger.warn("Could not download GIF video for message {}: HTTP {}.", messageId, response.code());
                    return false;
                }
                Files.copy(body.byteStream(), source, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
            }

            Process process = new ProcessBuilder("ffmpeg", "-nostdin", "-hide_banner", "-loglevel", "error",
                    "-y", "-i", source.toString(), "-t", "15", "-filter_complex",
                    "fps=12,scale=480:-1:force_original_aspect_ratio=decrease:flags=lanczos,split[a][b];"
                            + "[a]palettegen=max_colors=128[p];[b][p]paletteuse=dither=bayer:bayer_scale=5",
                    "-an", "-loop", "0", gif.toString())
                    .redirectErrorStream(true)
                    .redirectOutput(ProcessBuilder.Redirect.DISCARD)
                    .start();
            if (!process.waitFor(30, TimeUnit.SECONDS)) {
                process.destroyForcibly();
                logger.warn("GIF conversion timed out for message {}.", messageId);
                return false;
            }
            if (process.exitValue() != 0 || Files.size(gif) == 0) {
                logger.warn("GIF conversion failed for message {} (exit {}).", messageId, process.exitValue());
                return false;
            }
            builder.addAttachment(Files.readAllBytes(gif), "gif-" + messageId + ".gif");
            return true;
        } catch (IOException exception) {
            logger.warn("Could not convert GIF video for message {}.", messageId, exception);
            return false;
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            logger.warn("GIF conversion interrupted for message {}.", messageId, exception);
            return false;
        } finally {
            deleteTemporaryFile(source);
            deleteTemporaryFile(gif);
        }
    }

    private void deleteTemporaryFile(Path path) {
        if (path != null) {
            try {
                Files.deleteIfExists(path);
            } catch (IOException exception) {
                logger.warn("Could not remove temporary GIF file {}.", path, exception);
            }
        }
    }

    private void updateMessagePinCount(SingleReactionEvent event, Server server) {
        event.requestReaction().thenApply(reactionOp -> reactionOp.map(Reaction::getCount).orElse(0)).thenAccept(count -> {
            updateNumericPinCount(event, server, count);
        }).exceptionally(e -> {
            logger.warn("Could not update pin count for message {}; setting it to 0.", event.getMessageId(), e);
            updateNumericPinCount(event, server, 0);
            return null;
        });
    }

    private void updateNumericPinCount(SingleReactionEvent event, Server server, int count) {
        String serverPinEmojiMention = Luma.database.getServerPinEmojiMention(server).orElseThrow(AssertionError::new);

        Message pinnedMessage = event.requestMessage().join();
        ServerTextChannel pinsChannel = Luma.database.getServerPinChannel(server).orElseThrow(AssertionError::new);
        long notificationId = Luma.database.getPinNotificationId(event.getMessageId());
        Message pinNotification = Bot.api.getMessageById(notificationId, pinsChannel).join();
        IncomingWebhook pinWebhook = pinNotification.getAuthor().asWebhook()
                .orElseThrow(AssertionError::new).join()
                .asIncomingWebhook().orElseThrow(AssertionError::new);

        EmbedBuilder pinBox = new EmbedBuilder()
                .setColor(Color.RED)
                .setDescription(serverPinEmojiMention + " " + count + " - [Jump!](" + pinnedMessage.getLink().toString() + ")");

        // Bot.api.getUncachedMessageUtil().edit(pinWebhook.getId(), pinWebhook.getToken(),
        //        pinNotification.getId(), pinNotification.getContent(), true,
        //        pinBox, true).exceptionally(ExceptionLogger.get());
    }

    private Optional<IncomingWebhook> createPinWebhook(ServerTextChannel textChannel) {
        logger.info("Creating pin webhook in channel {}.", textChannel.getId());
        return Optional.of(textChannel.createWebhookBuilder()
                .setName("Luma Pins")
                .setAvatar(Bot.api.getYourself().getAvatar())
                .create().join());
    }
}
