package io.github.sendablemetatype.netty.channel.nethernet.engine;

import java.util.function.Supplier;

/** Per-channel choice of native backend. Each factory loads its binding before returning an engine. */
public enum EngineSelection {
    AUTO,
    LIBWEBRTC,
    LIBDATACHANNEL;

    /**
     * Creates the selected engine, preferring libwebrtc in automatic mode. Only failure to link a
     * provider permits fallback. Allocation, configuration and transport errors belong to the caller.
     */
    public NetherNetEngine create(Supplier<? extends NetherNetEngine> libwebrtc,
                                  Supplier<? extends NetherNetEngine> libdatachannel) {
        if (this == LIBDATACHANNEL) {
            return libdatachannel.get();
        }
        if (this == LIBWEBRTC) {
            return libwebrtc.get();
        }
        try {
            return libwebrtc.get();
        } catch (LinkageError first) {
            try {
                return libdatachannel.get();
            } catch (LinkageError second) {
                LinkageError unavailable = new LinkageError("Neither NetherNet native engine could load", first);
                unavailable.addSuppressed(second);
                throw unavailable;
            }
        }
    }
}
