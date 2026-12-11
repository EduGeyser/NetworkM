package io.github.sendablemetatype.netty.channel.nethernet.engine.datachannel;

import io.github.sendablemetatype.netty.channel.nethernet.engine.ChannelParameters;
import io.github.sendablemetatype.netty.channel.nethernet.engine.CloseCause;
import io.github.sendablemetatype.netty.channel.nethernet.engine.DataLink;
import io.github.sendablemetatype.netty.channel.nethernet.engine.DataLinkClosedException;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.util.internal.logging.InternalLogger;
import io.netty.util.internal.logging.InternalLoggerFactory;
import tel.schich.libdatachannel.DataChannel;
import tel.schich.libdatachannel.DataChannelCallback;
import tel.schich.libdatachannel.DataChannelInitSettings;
import tel.schich.libdatachannel.DataChannelReliability;

import java.nio.ByteBuffer;
import java.util.Objects;
import java.util.OptionalInt;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

final class DataChannelLink implements DataLink {
    private static final InternalLogger log = InternalLoggerFactory.getInstance(DataChannelLink.class);

    private final DataChannelPeer peer;
    private final ChannelParameters parameters;
    private volatile DataChannel channel;

    // The lock covers reservations and buffered-amount snapshots as one count.
    private int pendingBytes;
    private int nativeBytes;
    private long lowWatermark;
    private boolean open;
    private CloseCause closeCause;
    private boolean pollScheduled;

    DataChannelLink(DataChannelPeer peer, ChannelParameters parameters) {
        this.peer = peer;
        this.parameters = Objects.requireNonNull(parameters, "parameters");
    }

    static ChannelParameters remoteParameters(DataChannel channel) {
        DataChannelReliability reliability = channel.reliability();
        OptionalInt retransmits = OptionalInt.empty();
        OptionalInt lifetime = OptionalInt.empty();
        if (reliability.isUnreliable()) {
            int millis = Math.toIntExact(reliability.maxPacketLifeTime().toMillis());
            if (millis > 0) {
                lifetime = OptionalInt.of(millis);
            } else {
                retransmits = OptionalInt.of(reliability.maxRetransmits());
            }
        }
        return new ChannelParameters(channel.label(), !reliability.isUnordered(), retransmits, lifetime,
                false, channel.protocol());
    }

    DataChannelInitSettings settings() {
        DataChannelReliability reliability = new DataChannelReliability(!parameters.ordered(), !parameters.reliable(),
                parameters.maxPacketLifeTimeMs().orElse(0), parameters.maxRetransmits().orElse(0));
        return DataChannelInitSettings.DEFAULT.withReliability(reliability)
                .withProtocol(parameters.protocol()).withNegotiated(parameters.negotiated());
    }

    DataChannel channel() {
        return channel;
    }

    void attach(DataChannel channel) {
        this.channel = channel;
        channel.onOpen.register(ignored -> opened());
        channel.onClosed.register(ignored -> closed(peer.closeCause(CloseCause.REMOTE_CLOSED)));
        channel.onError.register((ignored, error) -> {
            log.debug("libdatachannel link error: {}", error);
            if (channel.isClosed()) {
                closed(peer.closeCause(CloseCause.TRANSPORT_FAILED));
            }
        });
        channel.onMessage.register(DataChannelCallback.Message.handleBytes(
                (ignored, message) -> message(message, true),
                (ignored, message) -> message(message, false)));
        channel.onBufferedAmountLow.register(ignored -> sampleQueue(0));
        if (channel.isOpen()) {
            opened();
        } else if (channel.isClosed()) {
            closed(peer.closeCause(CloseCause.REMOTE_CLOSED));
        }
    }

    private void opened() {
        synchronized (this) {
            if (open || closeCause != null || peer.closing()) {
                return;
            }
            open = true;
        }
        peer.notifyListener(l -> l.onChannelOpen(this));
    }

    private void message(ByteBuffer message, boolean binary) {
        synchronized (this) {
            if (!open) {
                return;
            }
        }
        if (binary) {
            peer.notifyListener(l -> l.onMessage(this, message));
        } else {
            peer.notifyListener(l -> l.onTextMessage(this, message));
        }
    }

    void closed(CloseCause cause) {
        synchronized (this) {
            if (closeCause != null || peer.closing()) {
                return;
            }
            open = false;
            closeCause = cause;
            nativeBytes = 0;
        }
        peer.notifyListener(l -> l.onChannelClosed(this, cause));
    }

    synchronized void terminated() {
        open = false;
        nativeBytes = 0;
        channel = null;
    }

    @Override
    public ChannelParameters parameters() {
        return parameters;
    }

    @Override
    public void send(ByteBuffer message, Consumer<Throwable> completion) {
        Objects.requireNonNull(message, "message");
        Objects.requireNonNull(completion, "completion");
        Throwable refusal;
        synchronized (this) {
            int length = message.remaining();
            refusal = refusal();
            if (refusal == null && (long) pendingBytes + nativeBytes + length > SEND_QUEUE_CAPACITY) {
                refusal = new IllegalStateException("The libdatachannel send queue is full");
            }
            if (refusal == null) {
                ByteBuf copy = PooledByteBufAllocator.DEFAULT.directBuffer(length, length);
                boolean submitted = false;
                pendingBytes += length;
                try {
                    copy.writeBytes(message.duplicate());
                    submitted = peer.submit(() -> sendCopy(copy, completion));
                    if (submitted) {
                        return;
                    }
                } finally {
                    if (!submitted) {
                        pendingBytes -= length;
                        copy.release();
                    }
                }
                refusal = DataChannelPeer.closed();
            }
        }
        complete(completion, refusal);
    }

    private Throwable refusal() {
        if (peer.closing()) {
            return DataChannelPeer.closed();
        }
        if (closeCause != null) {
            return new DataLinkClosedException(closeCause);
        }
        return open ? null : new IllegalStateException("The libdatachannel link is still connecting");
    }

    private void sendCopy(ByteBuf copy, Consumer<Throwable> completion) {
        int length = copy.readableBytes();
        Throwable refusal;
        try {
            synchronized (this) {
                refusal = refusal();
            }
            if (refusal == null) {
                try {
                    channel.sendMessage(copy.nioBuffer());
                } catch (RuntimeException e) {
                    // SCTP can end before native teardown marks the link closed.
                    CloseCause cause = peer.closeCause(channel.isOpen() ? null : CloseCause.REMOTE_CLOSED);
                    if (cause == null) {
                        refusal = e;
                    } else {
                        closed(cause);
                        refusal = new DataLinkClosedException(cause);
                    }
                }
            }
        } finally {
            copy.release();
        }
        try {
            sampleQueue(length);
        } finally {
            complete(completion, refusal);
        }
    }

    private static void complete(Consumer<Throwable> completion, Throwable failure) {
        try {
            completion.accept(failure);
        } catch (RuntimeException e) {
            log.warn("A NetherNet send completion failed", e);
        }
    }

    @Override
    public synchronized long queuedBytes() {
        return (long) pendingBytes + nativeBytes;
    }

    @Override
    public void lowWatermark(long bytes) {
        if (bytes < 0) {
            throw new IllegalArgumentException("The low watermark must be nonnegative");
        }
        synchronized (this) {
            lowWatermark = bytes;
        }
        peer.submit(() -> sampleQueue(0));
    }

    private void sampleQueue(int sentBytes) {
        int buffered = 0;
        DataChannel current = channel;
        if (current != null && !peer.closing() && !current.isClosed()) {
            buffered = current.bufferedAmount();
        }
        boolean low;
        synchronized (this) {
            long previous = queuedBytes();
            pendingBytes -= sentBytes;
            nativeBytes = buffered;
            low = open && previous > lowWatermark && queuedBytes() <= lowWatermark;
        }
        if (low) {
            peer.notifyListener(l -> l.onQueueLow(this));
        }
        // The binding calls back at zero. Sample while the native queue is above zero
        // so queuedBytes and nonzero low watermarks track intermediate drops.
        if (buffered > 0 && !pollScheduled) {
            pollScheduled = true;
            CompletableFuture.delayedExecutor(20, TimeUnit.MILLISECONDS).execute(() -> peer.submit(() -> {
                pollScheduled = false;
                sampleQueue(0);
            }));
        }
    }
}
