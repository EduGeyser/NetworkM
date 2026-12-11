package io.github.sendablemetatype.netty.channel.nethernet;

import io.github.sendablemetatype.netty.channel.nethernet.engine.EndpointConfig;
import io.github.sendablemetatype.netty.channel.nethernet.engine.IceEndpoint;
import io.github.sendablemetatype.netty.channel.nethernet.engine.datachannel.DataChannelEngine;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@EnabledIfSystemProperty(named = "datachannel.nativeTests", matches = "true")
@Timeout(20)
class DataChannelEndpointNativeTest {
    private static final InetAddress LOOPBACK = InetAddress.ofLiteral("127.0.0.1");
    private final DataChannelEngine engine = new DataChannelEngine();
    private final LinkedBlockingQueue<IceEndpoint.HeldCheck> held = new LinkedBlockingQueue<>();
    private IceEndpoint endpoint;
    private InetSocketAddress local;

    @BeforeEach
    void open() throws Exception {
        try (var probe = new DatagramSocket(0, LOOPBACK)) {
            local = (InetSocketAddress) probe.getLocalSocketAddress();
        }
        endpoint = await(engine.openEndpoint(new EndpointConfig(local.getPort(), List.of(LOOPBACK))));
    }

    @AfterEach
    void close() throws Exception {
        await(engine.close());
    }

    @Test
    void monitorsFromTheBoundSocketAndReportsItsMapping() throws Exception {
        assertEquals(IceEndpoint.Sockets.NONE, await(endpoint.sockets()));
        var mapped = new InetSocketAddress("192.0.2.1", 41000);
        try (var server = new TestStunServer(LOOPBACK, mapped)) {
            var monitor = await(endpoint.monitorStun(server.address()));
            try (monitor) {
                assertEquals(List.of(local), await(endpoint.sockets()).bound());
                assertTrue(await(endpoint.sockets()).failed().isEmpty());
                IceEndpoint.StunReading reading;
                do {
                    reading = await(monitor.read());
                    if (reading.successfulResponses() > 0) break;
                    Thread.sleep(10);
                } while (true);
                assertEquals(IceEndpoint.StunReading.State.SUCCEEDED, reading.state());
                assertEquals(local, reading.local());
                assertEquals(server.address(), reading.server());
                assertEquals(mapped, reading.mapped());
            }
            assertInstanceOf(IllegalStateException.class,
                    assertThrows(ExecutionException.class, () -> await(monitor.read())).getCause());
        }
        await(endpoint.close());
        assertInstanceOf(IllegalStateException.class,
                assertThrows(ExecutionException.class, () -> await(endpoint.sockets())).getCause());
    }

    @Test
    void reportsTheRelayThatDeliveredTheHeldCheck() throws Exception {
        var declared = new InetSocketAddress("192.0.2.2", 42000);
        try (var server = new TestStunServer(LOOPBACK, null);
             var monitor = await(endpoint.monitorStun(server.address()));
             var relay = new TestProxyRelay(LOOPBACK, unused -> declared);
             var client = new DatagramSocket(0, LOOPBACK)) {
            endpoint.proxyRelays(List.of("127.0.0.0/8"));
            endpoint.onHeldCheck(held::add, Runnable::run);
            assertEquals(Optional.empty(), await(endpoint.relayOf(declared)));
            relay.forwardTo(local);
            sendCheck(client, relay.address(), "localOne", "test password");
            assertEquals(declared, nextHeld().remoteAddress());
            assertEquals(Optional.of(relay.flowDeclaring(declared).port()), await(endpoint.relayOf(declared)));
            endpoint.proxyRelays(List.of());
            assertEquals(Optional.empty(), await(endpoint.relayOf(declared)));
        }
    }

    @Test
    void holdsChecksWithDerivedPasswordsAndHonorsThePendingLimit() throws Exception {
        try (var server = new TestStunServer(LOOPBACK, null);
             var monitor = await(endpoint.monitorStun(server.address()));
             var client = new DatagramSocket(0, LOOPBACK);
             var secondClient = new DatagramSocket(0, LOOPBACK)) {
            byte[] key = "endpoint key".getBytes(US_ASCII);
            byte[] context = "test context".getBytes(US_ASCII);
            endpoint.derivedPasswords(context, Map.of("local", key));
            Arrays.fill(key, (byte) 0);
            Arrays.fill(context, (byte) 0);
            endpoint.heldCheckLimits(1, Duration.ofSeconds(10));
            endpoint.onHeldCheck(held::add, Runnable::run);
            await(endpoint.stats());
            sendCheck(client, local, "localOne", "unrelated password");
            awaitCounter(() -> endpoint.stats().toCompletableFuture().join().unauthenticated() > 0);
            assertTrue(held.isEmpty());
            // First 24 bytes of HMAC-SHA256("endpoint key", "test contextlocalOne"), Base64 encoded.
            sendCheck(client, local, "localOne", "GPZo/3v6ngmCyQ0csk9iWgOFKhQeaPcl");
            var first = nextHeld();
            assertEquals("localOne", first.localUfrag());
            assertEquals(client.getLocalSocketAddress(), first.remoteAddress());
            endpoint.clearDerivedPasswords();
            assertEquals(1, await(endpoint.stats()).pending());
            sendCheck(secondClient, local, "second", "second password");
            awaitCounter(() -> endpoint.stats().toCompletableFuture().join().pendingDropped() > 0);
            first.reject();
            assertEquals(0, await(endpoint.stats()).pending());
            sendCheck(secondClient, local, "second", "second password");
            assertEquals("second", nextHeld().localUfrag());
        }
    }

    @Test
    void warnsForFailedRelayConfigurationAndLogsClosedCallsAtDebug() throws Exception {
        var logger = Logger.getLogger("io.github.sendablemetatype.netty.channel.nethernet.engine.datachannel.DataChannelEndpoint");
        var records = new LinkedBlockingQueue<Level>();
        var capture = new Handler() {
            @Override
            public void publish(LogRecord record) {
                if (record.getMessage().contains("PROXY protocol relays")) records.add(record.getLevel());
            }

            @Override
            public void flush() {}

            @Override
            public void close() {}
        };
        Level previous = logger.getLevel();
        logger.setLevel(Level.ALL);
        logger.addHandler(capture);
        try (var server = new TestStunServer(LOOPBACK, null);
             var monitor = await(endpoint.monitorStun(server.address()))) {
            // Java accepts the abbreviated IPv4 address, while the native relay parser requires dotted quads.
            endpoint.proxyRelays(List.of("127.1"));
            assertEquals(Level.WARNING, records.poll(5, TimeUnit.SECONDS));
            await(endpoint.close());
            endpoint.proxyRelays(List.of());
            assertEquals(Level.FINE, records.poll(5, TimeUnit.SECONDS));
        } finally {
            logger.removeHandler(capture);
            logger.setLevel(previous);
        }
    }

    private IceEndpoint.HeldCheck nextHeld() throws InterruptedException {
        var check = held.poll(5, TimeUnit.SECONDS);
        assertNotNull(check, "Timed out waiting for the UDP check");
        return check;
    }

    private static void awaitCounter(BooleanSupplier ready) throws InterruptedException {
        long start = System.nanoTime();
        while (!ready.getAsBoolean()) {
            assertTrue(System.nanoTime() - start < TimeUnit.SECONDS.toNanos(5), "Timed out waiting for ICE stats");
            Thread.sleep(10);
        }
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(5, TimeUnit.SECONDS);
    }

    private static void sendCheck(DatagramSocket socket, InetSocketAddress destination,
                                  String localUfrag, String password) throws Exception {
        byte[] username = (localUfrag + ":remote").getBytes(US_ASCII);
        ByteBuffer packet = ByteBuffer.allocate(256);
        packet.putShort((short) 1).putShort((short) 0).putInt(0x2112a442);
        packet.putInt(socket.getLocalPort()).putLong(System.nanoTime());
        packet.putShort((short) 6).putShort((short) username.length).put(username);
        while (packet.position() % 4 != 0) packet.put((byte) 0);
        packet.putShort((short) 0x24).putShort((short) 4).putInt(2130706431);
        packet.putShort((short) 0x802a).putShort((short) 8).putLong(1);
        int integrity = packet.position();
        packet.putShort(2, (short) (integrity + 24 - 20));
        Mac mac = Mac.getInstance("HmacSHA1");
        mac.init(new SecretKeySpec(password.getBytes(US_ASCII), "HmacSHA1"));
        mac.update(packet.array(), 0, integrity);
        packet.putShort((short) 8).putShort((short) 20).put(mac.doFinal());
        socket.send(new DatagramPacket(packet.array(), packet.position(), destination));
    }
}
