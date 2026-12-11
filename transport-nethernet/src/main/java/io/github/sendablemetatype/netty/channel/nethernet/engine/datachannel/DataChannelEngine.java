package io.github.sendablemetatype.netty.channel.nethernet.engine.datachannel;

import io.github.sendablemetatype.netty.channel.nethernet.engine.EndpointConfig;
import io.github.sendablemetatype.netty.channel.nethernet.engine.IceEndpoint;
import io.github.sendablemetatype.netty.channel.nethernet.engine.NetherNetEngine;
import io.github.sendablemetatype.netty.channel.nethernet.engine.Peer;
import io.github.sendablemetatype.netty.channel.nethernet.engine.PeerConfig;
import io.github.sendablemetatype.netty.channel.nethernet.engine.PeerListener;
import tel.schich.libdatachannel.LibDataChannel;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/** A libdatachannel engine. The binding shares its native runtime across engines in this JVM. */
public final class DataChannelEngine implements NetherNetEngine {
    private static final int CONTROL_THREADS = Math.clamp(Runtime.getRuntime().availableProcessors(), 2, 8);
    private final ExecutorService control = Executors.newFixedThreadPool(CONTROL_THREADS,
            Thread.ofPlatform().daemon().name("nethernet-datachannel-", 0).factory());
    private final Map<Object, Peer> peers = new HashMap<>();
    private final Map<Object, CompletableFuture<IceEndpoint>> endpoints = new HashMap<>();
    private CompletableFuture<Void> closed;

    public DataChannelEngine() {
        LibDataChannel.initialize();
    }

    @Override
    public synchronized Peer createPeer(PeerConfig config, PeerListener listener) {
        Objects.requireNonNull(config, "config");
        Objects.requireNonNull(listener, "listener");
        if (closed != null) {
            throw new IllegalStateException("The libdatachannel engine is closed");
        }
        if (config.endpoint() != null && endpoints.values().stream().noneMatch(
                stage -> !stage.isCompletedExceptionally() && stage.getNow(null) == config.endpoint())) {
            throw new IllegalArgumentException("The endpoint does not belong to this engine");
        }
        Object key = new Object();
        Peer peer = new DataChannelPeer(config, listener, control, () -> removePeer(key));
        peers.put(key, peer);
        return peer;
    }

    private synchronized void removePeer(Object key) {
        peers.remove(key);
    }

    @Override
    public synchronized CompletionStage<IceEndpoint> openEndpoint(EndpointConfig config) {
        Objects.requireNonNull(config, "config");
        if (closed != null) {
            return CompletableFuture.failedStage(new IllegalStateException("The libdatachannel engine is closed"));
        }
        Object key = new Object();
        CompletableFuture<IceEndpoint> opened = CompletableFuture.supplyAsync(
                () -> new DataChannelEndpoint(config, control, () -> removeEndpoint(key)), control);
        endpoints.put(key, opened);
        opened.whenComplete((endpoint, error) -> {
            if (error != null) {
                removeEndpoint(key);
            }
        });
        return opened.minimalCompletionStage();
    }

    private synchronized void removeEndpoint(Object key) {
        endpoints.remove(key);
    }

    @Override
    public CompletionStage<Void> close() {
        List<Peer> openPeers;
        List<CompletableFuture<IceEndpoint>> openEndpoints;
        CompletableFuture<Void> result;
        synchronized (this) {
            if (closed != null) {
                return closed.minimalCompletionStage();
            }
            result = closed = new CompletableFuture<>();
            openPeers = List.copyOf(peers.values());
            openEndpoints = List.copyOf(endpoints.values());
        }
        var peersDone = CompletableFuture.allOf(openPeers.stream().map(peer -> peer.close().toCompletableFuture())
                .toArray(CompletableFuture[]::new));
        peersDone.whenComplete((ignored, peerError) -> {
            var endpointsDone = CompletableFuture.allOf(openEndpoints.stream()
                    .map(opening -> opening.handle((endpoint, openError) -> endpoint)
                            .thenCompose(endpoint -> endpoint == null ? CompletableFuture.completedFuture(null)
                                    : endpoint.close()))
                    .toArray(CompletableFuture[]::new));
            endpointsDone.whenComplete((unused, endpointError) -> {
                control.shutdown();
                Throwable error = peerError == null ? endpointError : peerError;
                if (error == null) {
                    result.complete(null);
                } else {
                    result.completeExceptionally(error);
                }
            });
        });
        return result.minimalCompletionStage();
    }
}
