package io.github.sendablemetatype.netty.channel.nethernet.engine;

import io.github.sendablemetatype.netty.channel.nethernet.engine.datachannel.DataChannelEngine;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class EngineSelectionTest {
    @Test
    void autoPrefersWebRtcAndOnlyFallsBackOnLinkageFailure() {
        FakeEngine engine = new FakeEngine();
        assertSame(engine, EngineSelection.AUTO.create(() -> engine, () -> fail("unexpected load")));
        assertSame(engine, EngineSelection.AUTO.create(() -> { throw new UnsatisfiedLinkError(); }, () -> engine));
        assertThrows(IllegalStateException.class, () -> EngineSelection.AUTO.create(
                () -> { throw new IllegalStateException(); }, () -> fail("configuration failure hidden")));
    }

    @Test
    @EnabledIfSystemProperty(named = "datachannel.nativePlatform", matches = "linux-musl-.+")
    void autoSelectsDataChannelOnMuslWithoutLoadingWebRtc() throws Exception {
        NetherNetEngine engine = NativeEngines.create(EngineSelection.AUTO,
                () -> fail("AUTO attempted to load libwebrtc on musl"));
        try {
            assertInstanceOf(DataChannelEngine.class, engine);
        } finally {
            engine.close().toCompletableFuture().get(10, TimeUnit.SECONDS);
        }
    }

    @Test
    void retainsBothDiagnosticsAndHonorsForcedSelection() {
        var missing = new UnsatisfiedLinkError("libwebrtc");
        var incompatible = new UnsatisfiedLinkError("libdatachannel");
        var failure = assertThrows(LinkageError.class, () -> EngineSelection.AUTO.create(
                () -> { throw missing; }, () -> { throw incompatible; }));
        assertSame(missing, failure.getCause());
        assertArrayEquals(new Throwable[]{incompatible}, failure.getSuppressed());
        assertSame(missing, assertThrows(LinkageError.class, () -> EngineSelection.LIBWEBRTC.create(
                () -> { throw missing; }, () -> fail("explicit selection fell back"))));
        FakeEngine engine = new FakeEngine();
        assertSame(engine, EngineSelection.LIBDATACHANNEL.create(() -> fail("unexpected load"), () -> engine));
    }
}
