package io.github.sendablemetatype.netty.channel.nethernet.engine.datachannel;

import io.github.sendablemetatype.netty.channel.nethernet.engine.ChannelParameters;
import io.github.sendablemetatype.netty.channel.nethernet.engine.CloseCause;
import io.github.sendablemetatype.netty.channel.nethernet.engine.DataLink;
import io.github.sendablemetatype.netty.channel.nethernet.engine.IceCredentials;
import io.github.sendablemetatype.netty.channel.nethernet.engine.IceState;
import io.github.sendablemetatype.netty.channel.nethernet.engine.Peer;
import io.github.sendablemetatype.netty.channel.nethernet.engine.PeerConfig;
import io.github.sendablemetatype.netty.channel.nethernet.engine.PeerConfig.Role;
import io.github.sendablemetatype.netty.channel.nethernet.engine.PeerListener;
import io.github.sendablemetatype.netty.channel.nethernet.engine.PeerState;
import io.github.sendablemetatype.netty.channel.nethernet.engine.RemoteDescriptionRejectedException;
import io.github.sendablemetatype.netty.channel.nethernet.engine.TransportMetrics;
import io.github.sendablemetatype.netty.channel.nethernet.engine.TransportPath;
import io.netty.util.internal.logging.InternalLogger;
import io.netty.util.internal.logging.InternalLoggerFactory;
import tel.schich.libdatachannel.DataChannel;
import tel.schich.libdatachannel.GatheringState;
import tel.schich.libdatachannel.PeerConnection;
import tel.schich.libdatachannel.SessionDescriptionType;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutorService;
import java.util.function.Consumer;

final class DataChannelPeer implements Peer {
    private static final int TASKS_PER_DRAIN = 64;
    private static final InternalLogger log = InternalLoggerFactory.getInstance(DataChannelPeer.class);

    private final PeerConfig config;
    private final PeerListener listener;
    private final ExecutorService control;
    private final Runnable onRelease;
    private final ArrayDeque<Runnable> tasks = new ArrayDeque<>();
    private final CompletableFuture<Void> terminated = new CompletableFuture<>();
    private final CompletionStage<Void> closeStage = terminated.minimalCompletionStage();
    private final CompletableFuture<String> gathered = new CompletableFuture<>();
    private final List<DataChannelLink> links = new ArrayList<>();
    private final List<RemoteCandidate> heldRemoteCandidates = new ArrayList<>();
    private final List<Runnable> heldLocalEvents = new ArrayList<>();

    // Submissions synchronize on tasks. The drain owns the native peer and all negotiation state.
    private boolean draining;
    private boolean descriptionStarted;
    private boolean answerStarted;
    private volatile boolean closing;
    private PeerConnection peer;
    private CompletableFuture<String> localDescription;
    private boolean localDescriptionReturned;
    private boolean remoteDescriptionApplied;
    private boolean gatheringComplete;
    private Throwable failure;
    private CloseCause peerCloseCause;

    DataChannelPeer(PeerConfig config, PeerListener listener, ExecutorService control, Runnable onRelease) {
        this.config = Objects.requireNonNull(config, "config");
        this.listener = Objects.requireNonNull(listener, "listener");
        this.control = Objects.requireNonNull(control, "control");
        this.onRelease = Objects.requireNonNull(onRelease, "onRelease");
    }

    @Override
    public CompletionStage<String> answer(String offer) {
        Objects.requireNonNull(offer, "offer");
        requireRole(Role.ANSWERER);
        return describe(SessionDescriptionType.ANSWER, offer);
    }

    @Override
    public CompletionStage<String> offer() {
        requireRole(Role.OFFERER);
        return describe(SessionDescriptionType.OFFER, null);
    }

    private CompletionStage<String> describe(SessionDescriptionType type, String offer) {
        CompletableFuture<String> stage = new CompletableFuture<>();
        synchronized (tasks) {
            if (descriptionStarted) {
                throw new IllegalStateException("The peer already started negotiation");
            }
            descriptionStarted = true;
            if (!submit(() -> negotiate(stage, () -> {
                localDescription = stage;
                PeerConnection connection = connection();
                if (offer != null) {
                    applyRemoteDescription(offer, SessionDescriptionType.OFFER);
                }
                IceCredentials credentials = config.localCredentials();
                String descriptionType = type == SessionDescriptionType.OFFER ? "offer" : "answer";
                if (credentials == null) {
                    connection.setLocalDescription(descriptionType);
                } else {
                    connection.setLocalDescription(descriptionType, credentials.ufrag(), credentials.password());
                }
            }))) {
                stage.completeExceptionally(closed());
            }
        }
        return stage.minimalCompletionStage();
    }

    @Override
    public CompletionStage<Void> applyAnswer(String answer) {
        Objects.requireNonNull(answer, "answer");
        requireRole(Role.OFFERER);
        CompletableFuture<Void> stage = new CompletableFuture<>();
        synchronized (tasks) {
            if (!descriptionStarted || answerStarted) {
                throw new IllegalStateException("The peer needs an offer and can apply one answer");
            }
            answerStarted = true;
            if (!submit(() -> negotiate(stage, () -> {
                applyRemoteDescription(answer, SessionDescriptionType.ANSWER);
                stage.complete(null);
            }))) {
                stage.completeExceptionally(closed());
            }
        }
        return stage.minimalCompletionStage();
    }

    private void negotiate(CompletableFuture<?> stage, Negotiation step) {
        if (closing || failure != null) {
            stage.completeExceptionally(closing ? closed() : failure);
            return;
        }
        try {
            step.run();
        } catch (RemoteDescriptionRejectedException e) {
            stage.completeExceptionally(e);
            fail(e, CloseCause.REMOTE_DESCRIPTION_REJECTED);
        } catch (RuntimeException | LinkageError e) {
            stage.completeExceptionally(e);
            fail(e, CloseCause.NEGOTIATION_FAILED);
        }
    }

    private void applyRemoteDescription(String sdp, SessionDescriptionType type)
            throws RemoteDescriptionRejectedException {
        PeerConnection connection = connection();
        try {
            connection.setRemoteDescription(DataChannelSdp.withoutIdentity(sdp), type);
        } catch (RuntimeException e) {
            // Native diagnostics can include portions of the SDP, including credentials.
            log.debug("libdatachannel refused the remote {} ({})", type, e.getClass().getName());
            throw new RemoteDescriptionRejectedException("libdatachannel refused the remote " + type);
        }
        remoteDescriptionApplied = true;
        heldRemoteCandidates.forEach(this::applyCandidate);
        heldRemoteCandidates.clear();
    }

    @Override
    public void addRemoteCandidate(String candidate, String mid) {
        Objects.requireNonNull(candidate, "candidate");
        RemoteCandidate remote = new RemoteCandidate(DataChannelSdp.candidateLine(candidate), mid);
        submit(() -> {
            if (closing || failure != null) {
                return;
            }
            if (remoteDescriptionApplied) {
                applyCandidate(remote);
            } else {
                heldRemoteCandidates.add(remote);
            }
        });
    }

    private void applyCandidate(RemoteCandidate remote) {
        try {
            peer.addRemoteCandidate(remote.line(), remote.mid());
        } catch (RuntimeException e) {
            log.debug("libdatachannel refused a remote ICE candidate", e);
        }
    }

    @Override
    public CompletionStage<String> gatheredLocalDescription() {
        return gathered.minimalCompletionStage();
    }

    @Override
    public DataLink openChannel(ChannelParameters parameters) {
        requireRole(Role.OFFERER);
        DataChannelLink link = new DataChannelLink(this, parameters);
        synchronized (tasks) {
            if (descriptionStarted) {
                throw new IllegalStateException("Data channels must open before the local offer");
            }
            if (!submit(() -> {
                if (closing || failure != null) {
                    return;
                }
                try {
                    DataChannel channel = connection().createDataChannel(parameters.label(), link.settings());
                    links.add(link);
                    link.attach(channel);
                } catch (RuntimeException | LinkageError e) {
                    fail(e, CloseCause.NEGOTIATION_FAILED);
                }
            })) {
                throw closed();
            }
        }
        return link;
    }

    @Override
    public CompletionStage<TransportMetrics> metrics() {
        CompletableFuture<TransportMetrics> result = new CompletableFuture<>();
        if (!submit(() -> {
            try {
                result.complete(closing || peer == null || peerCloseCause != null
                        ? TransportMetrics.NONE : DataChannelConfiguration.metrics(peer));
            } catch (RuntimeException e) {
                result.completeExceptionally(e);
            }
        })) {
            result.complete(TransportMetrics.NONE);
        }
        return result.minimalCompletionStage();
    }

    @Override
    public CompletionStage<Void> close() {
        synchronized (tasks) {
            if (!closing) {
                closing = true;
                enqueue(this::terminate);
            }
        }
        return closeStage;
    }

    boolean submit(Runnable task) {
        synchronized (tasks) {
            if (closing) {
                return false;
            }
            enqueue(task);
            return true;
        }
    }

    private void enqueue(Runnable task) {
        tasks.addLast(task);
        if (!draining) {
            draining = true;
            control.execute(this::drain);
        }
    }

    private void drain() {
        for (int completed = 0; ; completed++) {
            Runnable task;
            synchronized (tasks) {
                if (tasks.isEmpty()) {
                    draining = false;
                    return;
                }
                if (completed == TASKS_PER_DRAIN) {
                    // Keep ownership of this queue but give waiting peers and endpoints a turn.
                    control.execute(this::drain);
                    return;
                }
                task = tasks.removeFirst();
            }
            try {
                task.run();
            } catch (Throwable e) {
                log.warn("A libdatachannel peer task failed", e);
            }
        }
    }

    boolean closing() {
        return closing;
    }

    private void terminate() {
        IllegalStateException error = closed();
        if (localDescription != null) {
            localDescription.completeExceptionally(error);
        }
        gathered.completeExceptionally(error);
        heldRemoteCandidates.clear();
        heldLocalEvents.clear();
        links.forEach(DataChannelLink::terminated);
        links.clear();
        if (peer == null) {
            released(null);
        } else {
            try {
                peer.closeAsync().whenComplete((ignored, cause) -> released(cause));
            } catch (RuntimeException | LinkageError e) {
                released(e);
            }
        }
    }

    private void released(Throwable cause) {
        try {
            onRelease.run();
        } catch (RuntimeException e) {
            if (cause == null) {
                cause = e;
            } else {
                cause.addSuppressed(e);
            }
        }
        if (cause == null) {
            terminated.complete(null);
        } else {
            terminated.completeExceptionally(cause);
        }
    }

    private PeerConnection connection() {
        if (peer == null) {
            peer = DataChannelConfiguration.createPeer(config, this::submit);
            peer.onLocalDescription.register((connection, sdp, type) -> localDescription(sdp));
            peer.onLocalCandidate.register((connection, candidate, mid) -> localEvent(
                    () -> notifyListener(l -> l.onLocalCandidate(DataChannelSdp.candidateLine(candidate), mid))));
            peer.onGatheringStateChange.register((connection, state) -> {
                if (state == GatheringState.RTC_GATHERING_COMPLETE) {
                    localEvent(this::finishGathering);
                }
            });
            peer.onDataChannel.register((connection, channel) -> remoteChannel(channel));
            peer.onIceStateChange.register((connection, state) -> iceState(state));
            peer.onStateChange.register((connection, state) -> peerState(state));
            peer.onSelectedPair.register((connection, pair) -> {
                TransportPath path = DataChannelConfiguration.path(pair);
                notifyListener(l -> l.onPathSelected(path));
            });
        }
        return peer;
    }

    private void localDescription(String sdp) {
        if (closing || failure != null || localDescription == null || localDescriptionReturned) {
            return;
        }
        localDescription.complete(DataChannelSdp.withoutCandidates(sdp));
        localDescriptionReturned = true;
        heldLocalEvents.forEach(Runnable::run);
        heldLocalEvents.clear();
    }

    private void localEvent(Runnable event) {
        if (closing || failure != null || gatheringComplete) {
            return;
        }
        if (localDescriptionReturned) {
            event.run();
        } else {
            heldLocalEvents.add(event);
        }
    }

    private void finishGathering() {
        if (closing || gatheringComplete) {
            return;
        }
        gatheringComplete = true;
        notifyListener(PeerListener::onGatheringComplete);
        try {
            gathered.complete(DataChannelSdp.withEndOfCandidates(peer.localDescription()));
        } catch (RuntimeException e) {
            fail(e, CloseCause.NEGOTIATION_FAILED);
        }
    }

    private void remoteChannel(DataChannel channel) {
        if (closing) {
            return;
        }
        boolean keep = false;
        try {
            DataChannelLink link = new DataChannelLink(this, DataChannelLink.remoteParameters(channel));
            keep = config.role() == Role.ANSWERER && listener.onRemoteChannel(link) && !closing;
            if (keep) {
                links.add(link);
                link.attach(channel);
            }
        } catch (RuntimeException e) {
            log.warn("Handling an incoming libdatachannel link failed", e);
            keep = false;
        }
        if (!keep) {
            // The binding is still delivering its channel callback. Close on the next turn of the drain.
            submit(channel::close);
        }
    }

    private void iceState(tel.schich.libdatachannel.IceState state) {
        IceState mapped = switch (state) {
            case RTC_ICE_NEW -> IceState.NEW;
            case RTC_ICE_CHECKING -> IceState.CHECKING;
            case RTC_ICE_CONNECTED -> IceState.CONNECTED;
            case RTC_ICE_COMPLETED -> IceState.COMPLETED;
            case RTC_ICE_FAILED -> IceState.FAILED;
            case RTC_ICE_DISCONNECTED -> IceState.DISCONNECTED;
            case RTC_ICE_CLOSED -> IceState.CLOSED;
        };
        notifyListener(l -> l.onIceStateChange(mapped));
    }

    private void peerState(tel.schich.libdatachannel.PeerState state) {
        PeerState mapped = switch (state) {
            case RTC_CONNECTING -> PeerState.CONNECTING;
            case RTC_CONNECTED -> PeerState.CONNECTED;
            case RTC_DISCONNECTED -> PeerState.DISCONNECTED;
            case RTC_FAILED -> PeerState.FAILED;
            case RTC_CLOSED -> PeerState.CLOSED;
        };
        notifyListener(l -> l.onStateChange(mapped));
        if ((mapped == PeerState.FAILED || mapped == PeerState.CLOSED) && !closing) {
            CloseCause cause = closeCause(mapped == PeerState.FAILED ? CloseCause.TRANSPORT_FAILED : CloseCause.UNKNOWN);
            fail(new IllegalStateException("libdatachannel ended the peer: " + cause), cause);
        }
    }

    CloseCause closeCause(CloseCause fallback) {
        if (peerCloseCause != null) {
            return peerCloseCause;
        }
        return switch (peer.closeReason()) {
            case RTC_CLOSE_REASON_REMOTE_SHUTDOWN -> CloseCause.REMOTE_CLOSED;
            case RTC_CLOSE_REASON_REMOTE_ABORT -> CloseCause.REMOTE_ABORTED;
            case RTC_CLOSE_REASON_ICE_FAILED -> CloseCause.ICE_FAILED;
            case RTC_CLOSE_REASON_SCTP_TIMEOUT, RTC_CLOSE_REASON_TRANSPORT_FAILED -> CloseCause.TRANSPORT_FAILED;
            case RTC_CLOSE_REASON_NONE, RTC_CLOSE_REASON_LOCAL -> fallback;
        };
    }

    private void fail(Throwable error, CloseCause cause) {
        if (closing || failure != null) {
            return;
        }
        failure = error;
        peerCloseCause = cause;
        if (localDescription != null) {
            localDescription.completeExceptionally(error);
        }
        gathered.completeExceptionally(error);
        links.forEach(link -> link.closed(cause));
        notifyListener(l -> l.onClosed(cause));
    }

    void notifyListener(Consumer<PeerListener> event) {
        if (!closing) {
            try {
                event.accept(listener);
            } catch (RuntimeException e) {
                log.warn("A NetherNet peer listener failed", e);
            }
        }
    }

    private void requireRole(Role required) {
        if (config.role() != required) {
            throw new IllegalStateException("This operation requires an " + required + " peer");
        }
    }

    static IllegalStateException closed() {
        return new IllegalStateException("The libdatachannel peer is closed");
    }

    @FunctionalInterface
    private interface Negotiation {
        void run() throws RemoteDescriptionRejectedException;
    }

    private record RemoteCandidate(String line, String mid) {
    }
}
