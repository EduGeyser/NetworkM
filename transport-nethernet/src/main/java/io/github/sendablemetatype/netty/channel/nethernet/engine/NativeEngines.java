package io.github.sendablemetatype.netty.channel.nethernet.engine;

import io.github.sendablemetatype.netty.channel.nethernet.engine.datachannel.DataChannelEngine;
import io.github.sendablemetatype.netty.channel.nethernet.engine.webrtc.WebRtcEngine;
import tel.schich.libdatachannel.LibDataChannel;

import java.util.Objects;
import java.util.function.Supplier;

/** Creates an independently owned engine, loading the native implementation selected for this channel. */
public final class NativeEngines {
    private NativeEngines() {
    }

    public static NetherNetEngine create(EngineSelection selection) {
        return create(selection, () -> WebRtcEngine.builder().buildInitialized());
    }

    /** Allows applications to configure the preferred libwebrtc factory and logging settings. */
    public static NetherNetEngine create(EngineSelection selection, Supplier<? extends NetherNetEngine> libwebrtc) {
        Objects.requireNonNull(selection, "selection");
        return selection.create(() -> {
            if (selection == EngineSelection.AUTO && runsOnMusl()) {
                throw new UnsatisfiedLinkError("The bundled libwebrtc Linux natives require glibc");
            }
            return libwebrtc.get();
        }, DataChannelEngine::new);
    }

    private static boolean runsOnMusl() {
        if (!"Linux".equalsIgnoreCase(System.getProperty("os.name"))) {
            return false;
        }
        try {
            return LibDataChannel.platformClassifier().startsWith("linux-musl-");
        } catch (NoClassDefFoundError | UnsatisfiedLinkError unavailable) {
            // libdatachannel may be excluded or procfs unavailable. Let the actual loader decide.
            return false;
        }
    }
}
