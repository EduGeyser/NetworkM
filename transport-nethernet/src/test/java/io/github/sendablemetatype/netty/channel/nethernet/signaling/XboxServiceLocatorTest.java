package io.github.sendablemetatype.netty.channel.nethernet.signaling;

import com.sun.net.httpserver.HttpServer;
import io.github.sendablemetatype.netty.channel.nethernet.signaling.XboxServiceLocator.Endpoint;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Collections;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(30)
class XboxServiceLocatorTest {
    private static final String TOKEN = "MCToken test";
    /** More time than any lookup in these tests takes. */
    private static final Duration BUDGET = Duration.ofSeconds(20);
    private static final URI DISCOVERY = XboxServiceLocator.DISCOVERY;
    private static final URI NAMED_CONFIGURATION = URI.create("https://signaling-named.franchise.minecraft-services.net/api/v1.0/configuration");
    private static final URI KNOWN_CONFIGURATION = XboxServiceLocator.CONFIGURATION_SERVICE.resolve("/api/v1.0/configuration");
    private static final String DISCOVERY_ANSWER = "{\"result\":{\"serviceEnvironments\":{\"signaling-afd\":{\"prod\":"
            + "{\"serviceUri\":\"https://signaling-named.franchise.minecraft-services.net\"}}}}}";
    private static final URI WEST = URI.create("wss://signaling-tm-westeurope.franchise.minecraft-services.net/ws/v1.0/messaging/connect");
    private static final URI NORTH = URI.create("wss://signaling-tm-northeurope.franchise.minecraft-services.net/ws/v1.0/messaging/connect");
    private static final URI WITHOUT_REGION = URI.create("wss://signal.franchise.minecraft-services.net/ws/v1.0/messaging/connect");

    /** The requests made, as "address" or "address with token". */
    private final List<String> requests = Collections.synchronizedList(new ArrayList<>());
    private volatile String discoveryAnswer = DISCOVERY_ANSWER;
    private volatile String configurationAnswer = configuration("signaling-tm-westeurope", "00:00:48");
    /** While set, the configuration service answers only once this opens. */
    private volatile CountDownLatch gate;
    private volatile long nanoTime;

    /** Runs each lookup inside the call that starts it. */
    private final XboxServiceLocator locator = new XboxServiceLocator(this::answer, () -> nanoTime, Runnable::run);
    /** Runs each lookup on a thread of its own, as in production. */
    private final XboxServiceLocator background = new XboxServiceLocator(this::answer, () -> nanoTime,
            task -> Thread.ofVirtual().start(task));

    @Test
    void theAddressComesFromDiscoveryAndConfigurationAsAClientGetsIt() {
        Endpoint endpoint = locate(locator);

        assertEquals(new Endpoint(WEST, Duration.ofSeconds(48)), endpoint);
        assertEquals(List.of(DISCOVERY.toString(), NAMED_CONFIGURATION + " with token"), requests);
    }

    @Test
    void theRegionalHostIsKeptForLaterConnections() {
        locate(locator);
        configurationAnswer = configuration("signaling-tm-northeurope", "00:00:48");
        locator.stable(new Endpoint(WEST, Duration.ofSeconds(48)));

        assertEquals(WEST, locate(locator).service());
        assertEquals(2, requests.size(), "a kept host is not looked up again");
    }

    // Giving up on a host.

    @Test
    void aHostIsLookedUpAgainOnlyAfterThreeMinutesWithoutAStableConnection() {
        Endpoint west = locate(locator);
        configurationAnswer = configuration("signaling-tm-northeurope", "00:00:48");

        locator.failed(west);
        pass(Duration.ofSeconds(179));
        locator.failed(west);
        assertEquals(WEST, locate(locator).service(), "the service may still hold the previous socket");

        locator.stable(west);
        pass(Duration.ofMinutes(10));
        locator.failed(west);
        assertEquals(WEST, locate(locator).service(), "the time counts from the first failure after a stable connection");

        pass(Duration.ofSeconds(180));
        locator.failed(west);
        assertEquals(NORTH, locate(locator).service());
        assertEquals(List.of(DISCOVERY.toString(), NAMED_CONFIGURATION + " with token",
                        DISCOVERY.toString(), NAMED_CONFIGURATION + " with token"),
                requests, "discovery is requested again, so a configuration service that moved is found");
    }

    @Test
    void aHostIsGivenUpBeforeItIsUsedAgainOnceThreeMinutesHavePassed() {
        Endpoint west = locate(locator);
        configurationAnswer = configuration("signaling-tm-northeurope", "00:00:48");
        locator.failed(west);
        pass(XboxServiceLocator.FAILING_BEFORE_ASKING_AGAIN);

        assertEquals(NORTH, locate(locator).service());
    }

    // What a lookup falls back to.

    @Test
    void theKnownConfigurationServiceIsUsedWhenDiscoveryFails() {
        discoveryAnswer = null;

        assertEquals(WEST, locate(locator).service());
        assertEquals(List.of(DISCOVERY.toString(), KNOWN_CONFIGURATION + " with token"), requests);
    }

    @Test
    void theRegionalHostInTheDiscoveryDocumentIsKeptWhenTheConfigurationRequestFails() {
        discoveryAnswer = discovery("wss://signaling-tm-northeurope.franchise.minecraft-services.net");
        configurationAnswer = null;

        assertEquals(new Endpoint(NORTH, XboxServiceLocator.DEFAULT_PING_INTERVAL), locate(locator));

        configurationAnswer = configuration("signaling-tm-westeurope", "00:00:48");
        assertEquals(NORTH, locate(locator).service(), "a configuration service that works again must not move the region");
        assertEquals(2, requests.size());
    }

    @Test
    void theRegionalHostIsReadFromADiscoveryDocumentWithoutAConfigurationService() {
        discoveryAnswer = "{\"result\":{\"serviceEnvironments\":{\"signaling\":{\"prod\":"
                + "{\"serviceUri\":\"wss://signaling-tm-northeurope.franchise.minecraft-services.net\"}}}}}";
        configurationAnswer = null;

        assertEquals(NORTH, locate(locator).service());
        assertEquals(List.of(DISCOVERY.toString(), KNOWN_CONFIGURATION + " with token"), requests);
    }

    @Test
    void theRegionalHostInTheDiscoveryDocumentIsPreferredToTheGenericNameFromConfiguration() {
        discoveryAnswer = discovery("wss://signaling-tm-northeurope.franchise.minecraft-services.net");
        configurationAnswer = "{\"result\":{\"signalingUri\":\"wss://signal.franchise.minecraft-services.net\",\"pingFrequency\":\"00:00:30\"}}";

        assertEquals(new Endpoint(NORTH, Duration.ofSeconds(30)), locate(locator));
        assertEquals(NORTH, locate(locator).service());
        assertEquals(2, requests.size(), "the regional host is kept");
    }

    @Test
    void theGenericHostNameIsUsedButNotKeptWhenALookupFindsNoRegionalHost() {
        configurationAnswer = null;
        assertEquals(new Endpoint(WITHOUT_REGION, XboxServiceLocator.DEFAULT_PING_INTERVAL), locate(locator));

        configurationAnswer = configuration("signaling-tm-northeurope", "00:00:30");
        assertEquals(new Endpoint(NORTH, Duration.ofSeconds(30)), locate(locator));
    }

    @Test
    void theGenericHostNameIsNotKeptWhenAServiceReturnsIt() {
        configurationAnswer = "{\"result\":{\"signalingUri\":\"wss://signal.franchise.minecraft-services.net\"}}";
        assertEquals(WITHOUT_REGION, locate(locator).service());

        configurationAnswer = configuration("signaling-tm-northeurope", "00:00:48");
        assertEquals(NORTH, locate(locator).service(), "DNS resolves the generic name to varying regions");
    }

    @Test
    void theLastPingIntervalIsUsedWhenConfigurationFailsLater() {
        configurationAnswer = configuration("signaling-tm-westeurope", "00:00:30");
        forget(locate(locator));
        configurationAnswer = null;

        assertEquals(new Endpoint(WITHOUT_REGION, Duration.ofSeconds(30)), locate(locator));
    }

    @Test
    void aMissingPingFrequencyLeavesTheLastOneTheServiceReturned() {
        String withoutFrequency = "{\"result\":{\"signalingUri\":\"wss://signaling-tm-westeurope.franchise.minecraft-services.net\"}}";
        configurationAnswer = withoutFrequency;
        Endpoint first = locate(locator);
        assertEquals(new Endpoint(WEST, XboxServiceLocator.DEFAULT_PING_INTERVAL), first, "the service returned none yet");

        forget(first);
        configurationAnswer = configuration("signaling-tm-northeurope", "00:00:30");
        forget(locate(locator));
        configurationAnswer = withoutFrequency;

        assertEquals(new Endpoint(WEST, Duration.ofSeconds(30)), locate(locator));
    }

    @ParameterizedTest
    @ValueSource(strings = {"wss://signaling.example.net", "ws://signaling-tm-northeurope.franchise.minecraft-services.net"})
    void aHostInTheDiscoveryDocumentThatIsNotTrustedIsIgnored(String host) {
        discoveryAnswer = discovery(host);
        configurationAnswer = null;

        assertEquals(WITHOUT_REGION, locate(locator).service());
        assertEquals(List.of(DISCOVERY.toString(), NAMED_CONFIGURATION + " with token"), requests);
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "{\"result\":{\"signalingUri\":\"wss://signaling.example.net\",\"pingFrequency\":\"00:00:48\"}}",
            "{\"result\":{\"signalingUri\":\"wss://minecraft-services.net.example.net\",\"pingFrequency\":\"00:00:48\"}}",
            "{\"result\":{\"signalingUri\":\"ws://signaling-tm-westeurope.franchise.minecraft-services.net\"}}",
            "{\"result\":{\"signalingUri\":\"wss://signaling-tm-westeurope.franchise.minecraft-services.net:65536\"}}",
            "{\"result\":{}}",
            "not json"
    })
    void aConfigurationResponseWithoutATrustedHostIsNotFollowed(String answer) {
        configurationAnswer = answer;

        assertEquals(WITHOUT_REGION, locate(locator).service(), "the token must not go to " + answer);
    }

    // Lookups in the background.

    @Test
    void anAttemptThatCannotWaitLongEnoughGetsTheGenericNameAndTheNextOneTheHostTheLookupFound() throws Exception {
        gate = new CountDownLatch(1);

        assertEquals(WITHOUT_REGION, locate(background, Duration.ofMillis(50)).service());

        gate.countDown();
        assertEquals(WEST, locate(background, BUDGET).service());
        assertEquals(2, requests.size(), "the second attempt joined the lookup that was running");
    }

    @Test
    void anAttemptWithNoTimeToWaitStillStartsALookupForTheNextOne() throws Exception {
        gate = new CountDownLatch(1);

        assertEquals(WITHOUT_REGION, locate(background, Duration.ZERO).service());

        gate.countDown();
        assertEquals(WEST, serviceOnceALookupIsDone(Duration.ZERO));
    }

    @Test
    void afterALookupThatFoundNothingAnAttemptDoesNotWaitForTheNextLookup() throws Exception {
        configurationAnswer = null;
        assertEquals(WITHOUT_REGION, locate(background, BUDGET).service());
        configurationAnswer = configuration("signaling-tm-westeurope", "00:00:48");
        gate = new CountDownLatch(1);

        assertEquals(WITHOUT_REGION, locate(background, BUDGET).service(), "the lookup is still waiting for its response");

        gate.countDown();
        assertEquals(WEST, serviceOnceALookupIsDone(BUDGET), "the host the lookup found is used once it is known");
    }

    // The ping frequency.

    @ParameterizedTest
    @CsvSource({
            "00:00:48, 48000",
            "00:00:48.5000000, 48500",
            "00:01:30, 90000",
            "0.00:00:15, 15000"
    })
    void aTimeSpanIsReadAsThePingInterval(String text, long millis) {
        assertEquals(Duration.ofMillis(millis), XboxServiceLocator.parsePingFrequency(text));
    }

    @ParameterizedTest
    @ValueSource(strings = {"00:00:00", "00:00:02", "00:01:31", "00:02:00", "00:05:00", "1.00:00:00", "48", "00:48", "a:b:c", "",
            "00:01:-12", "00:01:NaN", "00:00:48:", "-00:00:48", "00:00:48.", "0:0:48", "00:00:99", " 00:00:48"})
    void anIntervalThatWouldDropTheSocketOrIsNoTimeSpanIsNotUsed(String text) {
        assertNull(XboxServiceLocator.parsePingFrequency(text));
    }

    // The real requests, against a local server.

    @Test
    void aRequestSendsTheGamesUserAgentAndTheTokenAndReturnsTheBody() throws Exception {
        try (LocalServer server = new LocalServer(200, "{}".getBytes(StandardCharsets.UTF_8));
             XboxServiceLocator real = new XboxServiceLocator()) {
            assertEquals("{}", real.fetch(server.uri, TOKEN));
            assertEquals("libhttpclient/1.0.0.0", server.userAgent.get());
            assertEquals(TOKEN, server.authorization.get());
        }
    }

    @Test
    void aResponseOtherThan200FailsTheRequest() throws Exception {
        try (LocalServer server = new LocalServer(503, "busy".getBytes(StandardCharsets.UTF_8));
             XboxServiceLocator real = new XboxServiceLocator()) {
            IOException failure = assertThrows(IOException.class, () -> real.fetch(server.uri, TOKEN));

            assertEquals("HTTP 503 from 127.0.0.1", failure.getMessage());
        }
    }

    @Test
    void aBodyOverTheSizeLimitFailsTheRequest() throws Exception {
        try (LocalServer server = new LocalServer(200, new byte[XboxServiceLocator.MAX_BODY_BYTES + 1]);
             XboxServiceLocator real = new XboxServiceLocator()) {
            assertThrows(IOException.class, () -> real.fetch(server.uri, TOKEN));
        }
    }

    @Test
    void aTokenThatIsNoValidHeaderValueStaysOutOfTheFailure() {
        try (XboxServiceLocator real = new XboxServiceLocator()) {
            IOException failure = assertThrows(IOException.class,
                    () -> real.fetch(URI.create("https://localhost/"), "MCToken secret\n"));

            assertFalse(failure.getMessage().contains("secret"), "the failure is logged");
        }
    }

    @Test
    void anExchangeThatMissesItsDeadlineFailsAndIsCancelled() {
        CompletableFuture<String> exchange = new CompletableFuture<>();

        assertThrows(IOException.class, () -> XboxServiceLocator.await(exchange, Duration.ofMillis(50)));

        assertTrue(exchange.isCancelled(), "a response whose body stalls must not stay open");
    }

    /** Answers every request with one status and body, and records two request headers. */
    private static final class LocalServer implements AutoCloseable {
        private final HttpServer server;
        private final URI uri;
        private final AtomicReference<String> userAgent = new AtomicReference<>();
        private final AtomicReference<String> authorization = new AtomicReference<>();

        private LocalServer(int status, byte[] body) throws IOException {
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/", exchange -> {
                userAgent.set(exchange.getRequestHeaders().getFirst("User-Agent"));
                authorization.set(exchange.getRequestHeaders().getFirst("Authorization"));
                exchange.sendResponseHeaders(status, body.length);
                try (var out = exchange.getResponseBody()) {
                    out.write(body);
                } catch (IOException ignored) {
                    // The client gave up on the body.
                }
            });
            server.start();
            uri = URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/");
        }

        @Override
        public void close() {
            server.stop(0);
        }
    }

    private String answer(URI uri, String authorization) throws IOException {
        requests.add(authorization == null ? uri.toString() : uri + " with token");
        CountDownLatch waitFor = gate;
        if (waitFor != null && !uri.equals(DISCOVERY)) {
            try {
                if (!waitFor.await(20, TimeUnit.SECONDS)) {
                    throw new IOException("The test never opened the gate");
                }
            } catch (InterruptedException e) {
                throw new IOException(e);
            }
        }
        String answer = uri.equals(DISCOVERY) ? discoveryAnswer : TOKEN.equals(authorization) ? configurationAnswer : null;
        if (answer == null) {
            throw new IOException("HTTP 503 from " + uri.getHost());
        }
        return answer;
    }

    private void pass(Duration time) {
        nanoTime += time.toNanos();
    }

    /** The endpoint fails for so long that the locator gives it up. */
    private void forget(Endpoint endpoint) {
        locator.failed(endpoint);
        pass(XboxServiceLocator.FAILING_BEFORE_ASKING_AGAIN);
        locator.failed(endpoint);
    }

    private static Endpoint locate(XboxServiceLocator locator) {
        return locator.locate(TOKEN, BUDGET).toCompletableFuture().join();
    }

    private static Endpoint locate(XboxServiceLocator locator, Duration budget) throws Exception {
        return locator.locate(TOKEN, budget).toCompletableFuture().get(15, TimeUnit.SECONDS);
    }

    /** Where attempts with this budget connect once the background lookup has had time to finish. */
    private URI serviceOnceALookupIsDone(Duration budget) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        URI service = locate(background, budget).service();
        while (service.equals(WITHOUT_REGION) && System.nanoTime() < deadline) {
            Thread.sleep(10);
            service = locate(background, budget).service();
        }
        return service;
    }

    private static String discovery(String signalingHost) {
        return "{\"result\":{\"serviceEnvironments\":{"
                + "\"signaling\":{\"prod\":{\"serviceUri\":\"" + signalingHost + "\"}},"
                + "\"signaling-afd\":{\"prod\":{\"serviceUri\":\"https://signaling-named.franchise.minecraft-services.net\"}}}}}";
    }

    private static String configuration(String host, String pingFrequency) {
        return "{\"result\":{\"signalingUri\":\"wss://" + host + ".franchise.minecraft-services.net\",\"pingFrequency\":\""
                + pingFrequency + "\"}}";
    }
}
