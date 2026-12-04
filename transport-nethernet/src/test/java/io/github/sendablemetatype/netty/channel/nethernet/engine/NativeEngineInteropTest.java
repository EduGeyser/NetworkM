package io.github.sendablemetatype.netty.channel.nethernet.engine;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import java.util.concurrent.TimeUnit;

@EnabledIfSystemProperty(named = "webrtc.nativeTests", matches = "true")
@EnabledIfSystemProperty(named = "datachannel.nativeTests", matches = "true")
class NativeEngineInteropTest {
    @Test
    void webRtcOfferer() throws Exception {
        exchange(EngineSelection.LIBWEBRTC, EngineSelection.LIBDATACHANNEL);
    }

    @Test
    void dataChannelOfferer() throws Exception {
        exchange(EngineSelection.LIBDATACHANNEL, EngineSelection.LIBWEBRTC);
    }

    private static void exchange(EngineSelection first, EngineSelection second) throws Exception {
        NetherNetEngine client = NativeEngines.create(first);
        try {
            NetherNetEngine server = NativeEngines.create(second);
            try {
                EngineConformanceTest.exchangeMessages(client, server);
            } finally {
                server.close().toCompletableFuture().get(20, TimeUnit.SECONDS);
            }
            // Closing another provider must leave this engine's runtime and port allocator usable.
            EngineConformanceTest.exchangeMessages(client, client);
        } finally {
            client.close().toCompletableFuture().get(20, TimeUnit.SECONDS);
        }
    }
}
