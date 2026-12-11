package io.github.sendablemetatype.netty.channel.nethernet.engine.datachannel;

import io.github.sendablemetatype.netty.channel.nethernet.engine.CandidatePolicy;
import io.github.sendablemetatype.netty.channel.nethernet.engine.EndpointConfig;
import io.github.sendablemetatype.netty.channel.nethernet.engine.PeerConfig;
import io.netty.util.internal.logging.InternalLogger;
import io.netty.util.internal.logging.InternalLoggerFactory;
import tel.schich.libdatachannel.IceUdpMuxListener;
import tel.schich.libdatachannel.IceUdpMuxListener.HeldRequest;
import tel.schich.libdatachannel.PeerConnectionConfiguration;
import tel.schich.libdatachannel.StunBinding;
import tel.schich.libdatachannel.StunUdpMuxMonitor;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.BindException;
import java.net.DatagramSocket;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.NetworkInterface;
import java.net.SocketException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.Supplier;

/** A logical libjuice endpoint with one native socket for each bound address. */
final class DataChannelEndpoint implements DataChannelIceEndpoint {
    private static final InternalLogger LOG = InternalLoggerFactory.getInstance(DataChannelEndpoint.class);
    private static final String UNKNOWN_BIND_REASON = "unrecognized reason, see the log";

    private final EndpointConfig config;
    private final ExecutorService control;
    private final Runnable onRelease;
    private final IceUdpMuxListener listener;
    // InetAddress equality omits the IPv6 scope.
    private final Map<String, InetSocketAddress> bound = new LinkedHashMap<>();
    private final Map<String, BindFailure> failed = new LinkedHashMap<>();
    private final Set<Monitor> monitors = new LinkedHashSet<>();
    // Native calls can block. Submission from an event loop only takes the short queue lock (this).
    private final Object nativeState = new Object();
    // Accessed under nativeState, along with bound and failed.
    private final AddressCache addressCache = new AddressCache();
    private CompletableFuture<?> tail = CompletableFuture.completedFuture(null);
    private volatile CompletableFuture<Void> closed;
    private List<String> relays = List.of();
    private int maxPending = 256;
    private long timeoutMillis = 5000;
    private volatile Handler heldHandler;

    DataChannelEndpoint(EndpointConfig config, ExecutorService control, Runnable onRelease) {
        this.config = config;
        this.control = control;
        this.onRelease = onRelease;
        requireFreePort(config);
        this.listener = IceUdpMuxListener.sharedEndpoint(config.port(), this::announce);
    }

    private static void requireFreePort(EndpointConfig config) {
        List<InetSocketAddress> addresses = config.addresses().isEmpty()
                ? List.of(new InetSocketAddress(config.port()))
                : config.addresses().stream().map(address -> new InetSocketAddress(address, config.port())).toList();
        for (InetSocketAddress address : addresses) {
            try (DatagramSocket probe = new DatagramSocket(null)) {
                probe.setReuseAddress(false);
                probe.bind(address);
            } catch (IOException e) {
                BindException taken = new BindException("UDP " + address + " is not available: " + e.getMessage());
                taken.initCause(e);
                throw new UncheckedIOException(taken);
            }
        }
    }

    @Override
    public int port() {
        return config.port();
    }

    @Override
    public PeerConnectionConfiguration configurePeer(PeerConnectionConfiguration settings, PeerConfig peer) {
        synchronized (nativeState) {
            if (closed != null) {
                throw new IllegalStateException("The ICE endpoint is closed");
            }
            CandidatePolicy policy = peer.candidates();
            List<InetAddress> localAddresses = config.addresses().isEmpty() && !policy.addresses().isEmpty()
                    ? policy.addresses() : addresses();
            for (InetAddress address : localAddresses) {
                if ((policy.ipv6() || !(address instanceof Inet6Address))
                        && (policy.addresses().isEmpty() || policy.addresses().stream()
                        .anyMatch(allowed -> allowed.getHostAddress().equals(address.getHostAddress())))) {
                    bind(address);
                }
            }
            return settings.withBindAddress(null).withEnableIceUdpMux(true).withIceUdpMuxDirect(true)
                    .withPortRangeBegin(port()).withPortRangeEnd(port());
        }
    }

    @Override
    public void onHeldCheck(Consumer<HeldCheck> handler, Executor executor) {
        Handler replacement = new Handler(Objects.requireNonNull(handler, "handler"),
                Objects.requireNonNull(executor, "executor"));
        apply("set held check handler", () -> {
            Handler previous = heldHandler;
            heldHandler = replacement;
            try {
                listener.configureEndpoint(maxPending, timeoutMillis, true);
            } catch (RuntimeException e) {
                heldHandler = previous;
                throw e;
            }
        });
    }

    @Override
    public void clearHeldCheckHandler() {
        apply("clear held check handler", () -> {
            listener.configureEndpoint(maxPending, timeoutMillis, false);
            heldHandler = null;
        });
    }

    @Override
    public void heldCheckLimits(int maxPending, Duration timeout) {
        long millis = Objects.requireNonNull(timeout, "timeout").toMillis();
        if (maxPending < 1 || millis < 1) {
            throw new IllegalArgumentException("Held checks require a positive limit and a timeout of at least 1 ms");
        }
        apply("set held check limits", () -> {
            listener.configureEndpoint(maxPending, millis, heldHandler != null);
            this.maxPending = maxPending;
            this.timeoutMillis = millis;
        });
    }

    @Override
    public void derivedPasswords(byte[] context, Map<String, byte[]> keys) {
        Map<String, byte[]> keyCopies = new LinkedHashMap<>();
        byte[] contextCopy = context.clone();
        try {
            keys.forEach((prefix, key) -> {
                if (prefix.isEmpty()) {
                    throw new IllegalArgumentException("Empty ufrag prefix");
                }
                keyCopies.put(prefix, key.clone());
            });
        } catch (RuntimeException e) {
            wipe(contextCopy, keyCopies);
            throw e;
        }
        query(() -> {
            listener.setAdmission(contextCopy, keyCopies);
            return null;
        }).whenComplete((ignored, error) -> {
            wipe(contextCopy, keyCopies);
            if (error != null) {
                LOG.warn("Could not set derived ICE passwords", error);
            }
        });
    }

    private static void wipe(byte[] context, Map<String, byte[]> keys) {
        Arrays.fill(context, (byte) 0);
        keys.values().forEach(secret -> Arrays.fill(secret, (byte) 0));
    }

    @Override
    public void clearDerivedPasswords() {
        apply("clear derived passwords", listener::clearAdmission);
    }

    @Override
    public void proxyRelays(List<String> relays) {
        List<String> entries = List.copyOf(relays);
        entries.forEach(DataChannelEndpoint::requireRelay);
        apply("set PROXY protocol relays", () -> {
            IceUdpMuxListener.setProxyProtocol(null, port(), entries);
            this.relays = entries;
        });
    }

    private static void requireRelay(String relay) {
        int slash = relay.indexOf('/');
        try {
            InetAddress address = InetAddress.ofLiteral(slash < 0 ? relay : relay.substring(0, slash));
            if (slash >= 0) {
                int prefix = Integer.parseInt(relay.substring(slash + 1));
                if (prefix < 0 || prefix > address.getAddress().length * Byte.SIZE) {
                    throw new IllegalArgumentException("Invalid prefix size");
                }
            }
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Not a numeric address or CIDR range: " + relay, e);
        }
    }

    @Override
    public CompletionStage<Optional<InetSocketAddress>> relayOf(InetSocketAddress client) {
        Objects.requireNonNull(client, "client");
        return query(() -> Optional.ofNullable(IceUdpMuxListener.proxyRelay(null, port(), client)));
    }

    @Override
    public CompletionStage<StunMonitor> monitorStun(InetSocketAddress server) {
        Objects.requireNonNull(server, "server");
        return query(() -> {
            if (server.isUnresolved() || server.getPort() == 0) {
                throw new IllegalArgumentException("A resolved STUN server and port are required");
            }
            InetSocketAddress local = bindForMonitor(server);
            var monitor = new Monitor(listener.monitorStun(server.getAddress().getHostAddress(),
                    server.getPort(), local.getAddress()), server, local);
            monitors.add(monitor);
            return monitor;
        });
    }

    @Override
    public CompletionStage<Stats> stats() {
        return query(() -> {
            var stats = listener.statistics();
            return new Stats(stats.received(), stats.bytesReceived(), stats.sent(), stats.bytesSent(),
                    stats.unroutable(), stats.unauthenticated(), stats.pendingDropped(), stats.notifications(),
                    stats.replayed(), stats.expired(), stats.applicationRejected(), stats.relayDropped(),
                    stats.relayFiltered(), stats.mappedTuples(), stats.agents(), stats.pendingRequests());
        });
    }

    @Override
    public CompletionStage<Sockets> sockets() {
        return query(() -> new Sockets(List.copyOf(bound.values()), List.copyOf(failed.values())));
    }

    @Override
    public synchronized CompletionStage<Void> close() {
        if (closed == null) {
            closed = enqueue(() -> {
                heldHandler = null;
                RuntimeException failure = null;
                for (Monitor monitor : List.copyOf(monitors)) {
                    try {
                        monitor.release();
                    } catch (RuntimeException e) {
                        failure = append(failure, e);
                    }
                }
                try {
                    if (!relays.isEmpty()) {
                        IceUdpMuxListener.setProxyProtocol(null, port(), List.of());
                    }
                } catch (RuntimeException e) {
                    failure = append(failure, e);
                }
                try {
                    listener.close();
                } catch (RuntimeException e) {
                    failure = append(failure, e);
                }
                if (failure != null) {
                    throw failure;
                }
                return null;
            });
            closed.whenComplete((ignored, error) -> onRelease.run());
        }
        return closed.minimalCompletionStage();
    }

    private static RuntimeException append(RuntimeException failure, RuntimeException next) {
        if (failure == null) {
            return next;
        }
        failure.addSuppressed(next);
        return failure;
    }

    private synchronized void apply(String action, Runnable operation) {
        if (closed != null) {
            LOG.debug("Could not {} on the closed ICE endpoint", action);
            return;
        }
        enqueue(() -> {
            operation.run();
            return null;
        }).whenComplete((ignored, error) -> {
            if (error != null) {
                LOG.warn("Could not {} on the ICE endpoint", action, error);
            }
        });
    }

    private synchronized <T> CompletionStage<T> query(Supplier<T> operation) {
        if (closed != null) {
            return CompletableFuture.failedStage(new IllegalStateException("The ICE endpoint is closed"));
        }
        return enqueue(operation).minimalCompletionStage();
    }

    private <T> CompletableFuture<T> enqueue(Supplier<T> operation) {
        CompletableFuture<T> future = tail.handleAsync((ignored, error) -> {
            synchronized (nativeState) {
                return operation.get();
            }
        }, control);
        tail = future;
        return future;
    }

    private List<InetAddress> addresses() {
        return addressCache.resolve(config.addresses(), System.nanoTime(), DataChannelEndpoint::systemAddresses);
    }

    static final class AddressCache {
        private static final long TTL_NANOS = Duration.ofSeconds(1).toNanos();
        private List<InetAddress> snapshot;
        private long readAt;

        List<InetAddress> resolve(List<InetAddress> configured, long now, Supplier<List<InetAddress>> discover) {
            if (!configured.isEmpty()) {
                return configured;
            }
            if (snapshot == null || now - readAt >= TTL_NANOS) {
                snapshot = discover.get();
                readAt = now;
            }
            return snapshot;
        }
    }

    private static List<InetAddress> systemAddresses() {
        List<InetAddress> addresses = new ArrayList<>();
        try {
            var interfaces = NetworkInterface.getNetworkInterfaces();
            while (interfaces.hasMoreElements()) {
                NetworkInterface network = interfaces.nextElement();
                if (network.isUp() && !network.isLoopback()) {
                    network.inetAddresses().filter(address -> !address.isLinkLocalAddress())
                            .forEach(addresses::add);
                }
            }
        } catch (SocketException e) {
            throw new IllegalStateException("Cannot enumerate local ICE addresses", e);
        }
        return addresses.isEmpty() ? List.of(InetAddress.getLoopbackAddress()) : List.copyOf(addresses);
    }

    private InetSocketAddress bindForMonitor(InetSocketAddress server) {
        Map<String, InetAddress> candidates = new LinkedHashMap<>();
        try (DatagramSocket probe = new DatagramSocket(null)) {
            // Connecting an unbound UDP socket selects the operating system's source address.
            probe.connect(server);
            InetAddress source = probe.getLocalAddress();
            if (!source.isAnyLocalAddress() && (config.addresses().isEmpty()
                    || config.addresses().stream().anyMatch(address ->
                    address.getHostAddress().equals(source.getHostAddress())))) {
                candidates.put(source.getHostAddress(), source);
            }
        } catch (SocketException e) {
            LOG.debug("Could not determine a preferred address for the STUN server {}", server, e);
        }
        addresses().forEach(address -> candidates.putIfAbsent(address.getHostAddress(), address));
        boolean ipv6 = server.getAddress() instanceof Inet6Address;
        for (InetAddress candidate : candidates.values()) {
            if ((candidate instanceof Inet6Address) == ipv6) {
                bind(candidate);
                InetSocketAddress local = bound.get(candidate.getHostAddress());
                if (local != null) {
                    return local;
                }
            }
        }
        throw new IllegalStateException("No bound socket for the STUN server " + server);
    }

    private void bind(InetAddress address) {
        String host = address.getHostAddress();
        if (bound.containsKey(host)) {
            return;
        }
        var local = new InetSocketAddress(address, port());
        String reason = listener.bindEndpointAddress(address);
        if (reason == null) {
            failed.remove(host);
            bound.put(host, local);
        } else {
            String detail = reason.isBlank() ? UNKNOWN_BIND_REASON : reason;
            var failure = new BindFailure(local, detail);
            if (failure.equals(failed.put(host, failure))) {
                LOG.debug("Could not open shared ICE socket at {}: {}", local, detail);
            } else {
                LOG.warn("Could not open shared ICE socket at {}: {}", local, detail);
            }
        }
    }

    private void announce(HeldRequest request) {
        Handler handler = heldHandler;
        if (handler == null) {
            listener.rejectHeld(request);
            return;
        }
        handler.executor.execute(() -> {
            try {
                handler.consumer.accept(new Held(request));
            } catch (RuntimeException e) {
                listener.rejectHeld(request);
                LOG.warn("Held ICE check handler failed", e);
            }
        });
    }

    private record Handler(Consumer<HeldCheck> consumer, Executor executor) {
    }

    private final class Held implements HeldCheck {
        private final HeldRequest request;

        Held(HeldRequest request) {
            this.request = request;
        }

        @Override
        public InetSocketAddress localAddress() {
            return new InetSocketAddress(InetAddress.ofLiteral(request.localAddress()), port());
        }

        @Override
        public InetSocketAddress remoteAddress() {
            return new InetSocketAddress(InetAddress.ofLiteral(request.remoteAddress()), request.remotePort());
        }

        @Override
        public String localUfrag() {
            return request.localUfrag();
        }

        @Override
        public String remoteUfrag() {
            return request.remoteUfrag();
        }

        @Override
        public void reject() {
            apply("reject a held check", () -> listener.rejectHeld(request));
        }
    }

    private final class Monitor implements StunMonitor {
        private final StunUdpMuxMonitor monitor;
        private final InetSocketAddress server;
        private final InetSocketAddress local;
        private final AtomicBoolean closing = new AtomicBoolean();

        Monitor(StunUdpMuxMonitor monitor, InetSocketAddress server, InetSocketAddress local) {
            this.monitor = monitor;
            this.server = server;
            this.local = local;
        }

        @Override
        public CompletionStage<StunReading> read() {
            return query(() -> {
                if (closing.get()) {
                    throw new IllegalStateException("The STUN monitor is closed");
                }
                return monitor.binding(0).map(this::reading).orElseGet(() ->
                        new StunReading(server, local, null, StunReading.State.PENDING, 0, 0, 0, Optional.empty()));
            });
        }

        private StunReading reading(StunBinding binding) {
            InetSocketAddress mapped = binding.mappedAddress().isEmpty() ? null :
                    new InetSocketAddress(InetAddress.ofLiteral(binding.mappedAddress()), binding.mappedPort());
            StunReading.State state = StunReading.State.valueOf(binding.state().name());
            return new StunReading(server, local, mapped, state, binding.successfulResponses(),
                    binding.failedTransactions(), binding.mappingRevision(), binding.lastSuccessAge());
        }

        @Override
        public void close() {
            if (closing.compareAndSet(false, true)) {
                apply("close a STUN monitor", this::release);
            }
        }

        private void release() {
            monitor.close();
            monitors.remove(this);
        }
    }
}
