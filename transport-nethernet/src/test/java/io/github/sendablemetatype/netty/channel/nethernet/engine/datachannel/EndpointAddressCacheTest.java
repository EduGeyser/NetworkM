package io.github.sendablemetatype.netty.channel.nethernet.engine.datachannel;

import org.junit.jupiter.api.Test;

import java.net.InetAddress;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class EndpointAddressCacheTest {
    @Test
    void wildcardReusesTheSnapshotForOneSecondAndConfiguredAddressesSkipDiscovery() {
        var first = List.of(InetAddress.ofLiteral("192.0.2.1"));
        var second = List.of(InetAddress.ofLiteral("192.0.2.2"));
        var configured = List.of(InetAddress.ofLiteral("192.0.2.3"));
        var discoveries = new ArrayDeque<>(List.of(first, second));
        var cache = new DataChannelEndpoint.AddressCache();
        long start = 100;
        long expires = start + Duration.ofSeconds(1).toNanos();

        assertEquals(configured, cache.resolve(configured, start, discoveries::remove));
        assertEquals(first, cache.resolve(List.of(), start, discoveries::remove));
        assertEquals(first, cache.resolve(List.of(), expires - 1, discoveries::remove));
        assertEquals(configured, cache.resolve(configured, expires, discoveries::remove));
        assertEquals(second, cache.resolve(List.of(), expires, discoveries::remove));
        assertTrue(discoveries.isEmpty());
    }
}
