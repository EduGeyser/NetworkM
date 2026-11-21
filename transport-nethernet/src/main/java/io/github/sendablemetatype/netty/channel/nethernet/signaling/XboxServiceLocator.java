package io.github.sendablemetatype.netty.channel.nethernet.signaling;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.netty.util.internal.logging.InternalLogger;
import io.netty.util.internal.logging.InternalLoggerFactory;

import java.io.IOException;
import java.math.BigDecimal;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.channels.ClosedChannelException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Locale;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.LongSupplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Looks up which host the Xbox signaling socket connects to and how often it sends
 * {@code System_Ping}. A lookup requests Minecraft's discovery document and reads the address of
 * the configuration service from the {@code signaling-afd} entry. The configuration service
 * returns a regional WebSocket URL and a ping interval (captured 2026-11-11).
 *
 * <p>The host that a lookup finds is reused for every later connection. The services return a
 * different region from one request to the next. A socket that replaces one in another region can
 * leave other regions unable to reach the player while the socket itself keeps working (reproduced
 * 2026-11-11, see docs/xbox-signaling-service.md). A new lookup happens only after that host has
 * gone {@link #FAILING_BEFORE_ASKING_AGAIN} without a stable connection.
 *
 * <p>Lookups run in the background, one at a time, and never fail a connection attempt. While no
 * host is known, an attempt connects to the generic host name. Only the first attempt waits for
 * the lookup, and only as long as its caller allows.
 */
final class XboxServiceLocator implements AutoCloseable {
    private static final InternalLogger log = InternalLoggerFactory.getInstance(XboxServiceLocator.class);

    /**
     * Minecraft's discovery document, which lists the addresses of its services for one game
     * build. The build in the path is a fixed value. {@code MinecraftPE} is the retail application.
     * 1.26.66 was the newest retail version on 2026-11-20. Every version string tested that day
     * returned the same configuration service address, so the value doesn't need to follow new
     * releases. It isn't derived from a consumer's version list, because the format of such a list
     * can change.
     */
    static final URI DISCOVERY = URI.create("https://client.discovery.minecraft-services.net/api/v1.0/discovery/MinecraftPE/builds/1.26.66");
    /** The configuration service address that discovery returned on 2026-11-11, used when the discovery request fails. */
    static final URI CONFIGURATION_SERVICE = URI.create("https://signaling-afd.franchise.minecraft-services.net");
    /** The generic host name. DNS resolves it to varying regions, so it's only used while no regional host is known. */
    static final URI SERVICE_WITHOUT_REGION = URI.create("wss://signal.franchise.minecraft-services.net");
    static final String SOCKET_PATH = "/ws/v1.0/messaging/connect";
    /** The interval the configuration service returned on 2026-11-11. */
    static final Duration DEFAULT_PING_INTERVAL = Duration.ofSeconds(48);
    /**
     * The longest ping interval that is accepted from the service. It leaves a margin below the
     * roughly 2 min after which the service drops a socket that sends no request (captured
     * 2026-11-11).
     */
    static final Duration MAX_PING_INTERVAL = Duration.ofSeconds(90);
    /**
     * How long the kept host must go without a stable connection, counted from the first failure,
     * before a new lookup. The wait is meant to let the service drop the previous socket first,
     * which it did about 120 s after that socket's last request (captured 2026-11-11). It's a
     * threshold for giving up on a host, not a guarantee, because a connection that failed after
     * its WebSocket upgrade was open more recently.
     */
    static final Duration FAILING_BEFORE_ASKING_AGAIN = Duration.ofMinutes(3);
    /** The deadline for each of a lookup's two requests. */
    static final Duration REQUEST_DEADLINE = Duration.ofSeconds(5);
    /** The discovery document was about 7 KB on 2026-11-20. */
    static final int MAX_BODY_BYTES = 1 << 20;

    /** The user agent of the game's HTTP requests. Its WebSocket requests capitalize it differently (captured 2026-11-20). */
    private static final String HTTP_USER_AGENT = "libhttpclient/1.0.0.0";
    /** The token is sent to the addresses these services return, so only hosts under this suffix are accepted. */
    private static final String TRUSTED_HOST_SUFFIX = ".minecraft-services.net";
    private static final Pattern TIME_SPAN = Pattern.compile(
            "(?:(\\d{1,8})\\.)?([01]\\d|2[0-3]):([0-5]\\d):([0-5]\\d)(?:\\.(\\d{1,7}))?");

    /**
     * Where one socket connects and how often it sends {@code System_Ping}.
     *
     * @param service      the WebSocket address, path included
     * @param pingInterval the time between two pings
     */
    record Endpoint(URI service, Duration pingInterval) {
    }

    /**
     * What the discovery document says about signaling.
     *
     * @param configurationService the address of the configuration service
     * @param signalingHost        the regional WebSocket host the document contains directly, or
     *                             null if it has none that is usable
     */
    record Discovery(URI configurationService, URI signalingHost) {
    }

    /** Gets one resource over HTTPS and waits for it. */
    @FunctionalInterface
    interface Fetcher {
        /**
         * @param authorization the {@code Authorization} header value, or null to send none
         * @return the body of a 200 response
         * @throws IOException for any other response, or when no complete response arrives in time
         */
        String get(URI uri, String authorization) throws IOException;
    }

    private final Fetcher fetcher;
    private final LongSupplier nanoClock;
    private final Executor lookupExecutor;

    private volatile Duration lastPingInterval = DEFAULT_PING_INTERVAL;
    private volatile boolean closed;

    // Guarded by this.
    private HttpClient client;
    private Endpoint kept;
    // The lookup that is running, if any. It completes with the endpoint to connect to.
    private CompletableFuture<Endpoint> lookup;
    // Whether the last lookup that finished found no regional host.
    private boolean lookupFailed;
    // Time of the first failure of the kept host since its last stable connection.
    private boolean failing;
    private long failingSinceNanos;

    XboxServiceLocator() {
        this.fetcher = this::fetch;
        this.nanoClock = System::nanoTime;
        // A lookup spends its time waiting for two responses, so it gets a virtual thread.
        this.lookupExecutor = task -> Thread.ofVirtual().name("xbox-signaling-lookup").start(task);
    }

    /** For tests, which supply the service responses, control the clock and decide when a lookup runs. */
    XboxServiceLocator(Fetcher fetcher, LongSupplier nanoClock, Executor lookupExecutor) {
        this.fetcher = Objects.requireNonNull(fetcher, "fetcher");
        this.nanoClock = Objects.requireNonNull(nanoClock, "nanoClock");
        this.lookupExecutor = Objects.requireNonNull(lookupExecutor, "lookupExecutor");
    }

    /**
     * Returns the kept host. While there is none, starts a lookup unless one is running, and
     * returns the generic host name if the lookup isn't done in time.
     *
     * @param token  the {@code Authorization} header value the socket will connect with
     * @param budget how long the caller can wait for a lookup
     * @return the endpoint for the next connection attempt; the stage never fails
     */
    CompletionStage<Endpoint> locate(String token, Duration budget) {
        CompletableFuture<Endpoint> running;
        Endpoint generic;
        boolean start;
        boolean wait;
        synchronized (this) {
            forgetIfExpired();
            if (kept != null) {
                return CompletableFuture.completedFuture(kept);
            }
            generic = generic();
            if (closed) {
                return CompletableFuture.completedFuture(generic);
            }
            // After a lookup that found nothing, attempts connect at once while the next lookup
            // runs. Otherwise every attempt would spend part of its time on a lookup that keeps
            // failing.
            wait = !lookupFailed && budget.isPositive();
            start = lookup == null;
            if (start) {
                lookup = new CompletableFuture<>();
            }
            running = lookup;
        }
        if (start) {
            try {
                lookupExecutor.execute(() -> finish(running, find(token)));
            } catch (RejectedExecutionException e) {
                finish(running, null);
            }
        }
        return wait
                ? running.copy().completeOnTimeout(generic, budget.toMillis(), TimeUnit.MILLISECONDS)
                : CompletableFuture.completedFuture(running.getNow(generic));
    }

    /** A connection to the endpoint has lasted long enough to count as stable. */
    synchronized void stable(Endpoint endpoint) {
        if (endpoint.equals(kept)) {
            failing = false;
        }
    }

    /**
     * A connection attempt to the endpoint failed for a reason other than its token, or a
     * connection to it ended before it was stable.
     */
    synchronized void failed(Endpoint endpoint) {
        if (!endpoint.equals(kept)) {
            return;
        }
        if (!failing) {
            failing = true;
            failingSinceNanos = nanoClock.getAsLong();
        } else {
            forgetIfExpired();
        }
    }

    @Override
    public synchronized void close() {
        closed = true;
        if (client != null) {
            // shutdownNow() rather than close(), because close() waits for requests in flight
            // and the caller may be an event loop.
            client.shutdownNow();
            client = null;
        }
    }

    // Called with the lock held, on a failure and before the kept host is used again, so that a
    // retry that comes after the time has passed doesn't go to the host once more.
    private void forgetIfExpired() {
        if (kept != null && failing && nanoClock.getAsLong() - failingSinceNanos >= FAILING_BEFORE_ASKING_AGAIN.toNanos()) {
            log.info("No stable connection to {} for {} min; looking up the Xbox signaling host again",
                    kept.service().getHost(), FAILING_BEFORE_ASKING_AGAIN.toMinutes());
            kept = null;
            failing = false;
        }
    }

    private Endpoint generic() {
        return new Endpoint(SERVICE_WITHOUT_REGION.resolve(SOCKET_PATH), lastPingInterval);
    }

    /** Ends the running lookup with the regional endpoint it found, or null if it found none. */
    private void finish(CompletableFuture<Endpoint> running, Endpoint found) {
        Endpoint result;
        synchronized (this) {
            lookup = null;
            lookupFailed = found == null;
            if (found != null) {
                kept = found;
                failing = false;
                log.info("Xbox signaling connects to {}, pinging every {} s", found.service().getHost(),
                        BigDecimal.valueOf(found.pingInterval().toMillis(), 3).stripTrailingZeros().toPlainString());
            }
            result = found != null ? found : generic();
        }
        running.complete(result);
    }

    /**
     * Runs one lookup and waits for its responses. The host from the configuration service comes
     * first, then the one in the discovery document. The generic host name doesn't count as a
     * regional host, even when a service returns it, because DNS resolves it to varying regions.
     *
     * @return the regional endpoint, or null if the lookup found none
     */
    private Endpoint find(String token) {
        try {
            Discovery discovery;
            try {
                discovery = parseDiscovery(fetcher.get(DISCOVERY, null));
            } catch (IOException | RuntimeException e) {
                log.debug("Could not read the discovery document ({}); using {}", describe(e), CONFIGURATION_SERVICE);
                discovery = new Discovery(CONFIGURATION_SERVICE, null);
            }
            Exception failure = null;
            try {
                Endpoint configured = parseConfiguration(
                        fetcher.get(discovery.configurationService().resolve("/api/v1.0/configuration"), token), lastPingInterval);
                lastPingInterval = configured.pingInterval();
                if (!generic(configured.service())) {
                    return configured;
                }
            } catch (IOException | RuntimeException e) {
                failure = e;
            }
            URI discovered = discovery.signalingHost();
            if (discovered != null && !generic(discovered)) {
                if (failure != null && !closed) {
                    log.warn("Could not reach the Xbox signaling configuration service ({}); using the host from the discovery document",
                            describe(failure));
                }
                return new Endpoint(discovered.resolve(SOCKET_PATH), lastPingInterval);
            }
            if (failure != null && !closed) {
                log.warn("Could not look up the Xbox signaling host ({}); connecting to {} meanwhile",
                        describe(failure), SERVICE_WITHOUT_REGION.getHost());
            }
            return null;
        } catch (RuntimeException e) {
            log.warn("The lookup of the Xbox signaling host failed: {}", describe(e));
            return null;
        }
    }

    /**
     * Reads {@code signaling-afd.prod.serviceUri} and {@code signaling.prod.serviceUri} from
     * {@code result.serviceEnvironments} of the discovery response. Each is read on its own, so
     * that one missing or unusable entry doesn't lose the other.
     */
    static Discovery parseDiscovery(String body) {
        JsonObject environments = JsonParser.parseString(body).getAsJsonObject()
                .getAsJsonObject("result")
                .getAsJsonObject("serviceEnvironments");
        URI configurationService = serviceUri(environments, "signaling-afd", "https");
        return new Discovery(configurationService != null ? configurationService : CONFIGURATION_SERVICE,
                serviceUri(environments, "signaling", "wss"));
    }

    /** @return {@code prod.serviceUri} of the entry if it's a trusted address with the scheme, otherwise null */
    private static URI serviceUri(JsonObject environments, String entry, String scheme) {
        try {
            return trusted(URI.create(environments.getAsJsonObject(entry).getAsJsonObject("prod").get("serviceUri").getAsString()), scheme);
        } catch (RuntimeException e) {
            return null;
        }
    }

    /**
     * {@code result.signalingUri} and {@code result.pingFrequency} of the configuration response.
     *
     * @param knownInterval the ping interval to use when the response has no usable frequency
     */
    static Endpoint parseConfiguration(String body, Duration knownInterval) {
        JsonObject result = JsonParser.parseString(body).getAsJsonObject().getAsJsonObject("result");
        URI host = trusted(URI.create(result.get("signalingUri").getAsString()), "wss");
        Duration interval = result.has("pingFrequency") && result.get("pingFrequency").isJsonPrimitive()
                ? parsePingFrequency(result.get("pingFrequency").getAsString()) : null;
        return new Endpoint(host.resolve(SOCKET_PATH), interval != null ? interval : knownInterval);
    }

    /**
     * Parses a .NET time span, {@code [d.]hh:mm:ss[.fffffff]}, which is the format the service
     * sends.
     *
     * @return the interval, or null if the text isn't a time span or the interval is outside 5 s to
     *         {@link #MAX_PING_INTERVAL}
     */
    static Duration parsePingFrequency(String text) {
        Matcher span = TIME_SPAN.matcher(text);
        if (!span.matches()) {
            return null;
        }
        Duration interval = Duration.ofDays(span.group(1) != null ? Long.parseLong(span.group(1)) : 0)
                .plusHours(Long.parseLong(span.group(2)))
                .plusMinutes(Long.parseLong(span.group(3)))
                .plusSeconds(Long.parseLong(span.group(4)));
        if (span.group(5) != null) {
            // Up to seven fractional digits, in units of 100 ns.
            interval = interval.plusNanos(Long.parseLong((span.group(5) + "000000").substring(0, 7)) * 100);
        }
        return interval.compareTo(Duration.ofSeconds(5)) < 0 || interval.compareTo(MAX_PING_INTERVAL) > 0
                ? null : interval;
    }

    private static boolean generic(URI service) {
        return service.getHost().equalsIgnoreCase(SERVICE_WITHOUT_REGION.getHost());
    }

    private static URI trusted(URI uri, String scheme) {
        String host = uri.getHost();
        int port = uri.getPort();
        if (!scheme.equalsIgnoreCase(uri.getScheme()) || host == null
                || !host.toLowerCase(Locale.ROOT).endsWith(TRUSTED_HOST_SUFFIX)
                || port == 0 || port > 65535) {
            throw new IllegalArgumentException("Not an address of Minecraft's services: " + uri);
        }
        return uri;
    }

    /** The {@link Fetcher} that sends real requests. */
    String fetch(URI uri, String authorization) throws IOException {
        HttpClient http;
        synchronized (this) {
            if (closed) {
                throw new ClosedChannelException();
            }
            if (client == null) {
                client = HttpClient.newBuilder().connectTimeout(REQUEST_DEADLINE).build();
            }
            http = client;
        }
        HttpRequest.Builder request = HttpRequest.newBuilder(uri)
                .header("User-Agent", HTTP_USER_AGENT)
                .GET();
        if (authorization != null) {
            try {
                request.header("Authorization", authorization);
            } catch (IllegalArgumentException e) {
                // The JDK's message quotes the value, which is the token, and failures are logged.
                throw new IOException("The token isn't a valid Authorization header value");
            }
        }
        HttpResponse<String> response = await(http.sendAsync(request.build(), XboxServiceLocator::bodyOf), REQUEST_DEADLINE);
        if (response.statusCode() != 200) {
            throw new IOException("HTTP " + response.statusCode() + " from " + uri.getHost());
        }
        return response.body();
    }

    /** Reads the body of a 200 response up to a size limit. The body of any other response is discarded. */
    private static HttpResponse.BodySubscriber<String> bodyOf(HttpResponse.ResponseInfo response) {
        return response.statusCode() == 200
                ? HttpResponse.BodySubscribers.limiting(HttpResponse.BodySubscribers.ofString(StandardCharsets.UTF_8), MAX_BODY_BYTES)
                : HttpResponse.BodySubscribers.replacing("");
    }

    /**
     * Waits for an exchange and cancels it if it isn't complete by the deadline. The request
     * timeout of the JDK's client is only guaranteed to cover the time until the response headers
     * arrive, so it can't stop a response whose body stalls.
     */
    static <T> T await(CompletableFuture<T> exchange, Duration deadline) throws IOException {
        try {
            return exchange.get(deadline.toMillis(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            exchange.cancel(true);
            throw new IOException("No complete response within " + deadline.toMillis() + " ms");
        } catch (InterruptedException e) {
            exchange.cancel(true);
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while waiting for a response");
        } catch (ExecutionException e) {
            throw e.getCause() instanceof IOException failure ? failure : new IOException(e.getCause());
        }
    }

    private static String describe(Throwable failure) {
        return failure.getClass().getSimpleName() + (failure.getMessage() != null ? ": " + failure.getMessage() : "");
    }
}
