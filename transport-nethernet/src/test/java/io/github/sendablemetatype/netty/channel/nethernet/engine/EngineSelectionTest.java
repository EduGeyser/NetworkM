package io.github.sendablemetatype.netty.channel.nethernet.engine;

import org.junit.jupiter.api.Test;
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
