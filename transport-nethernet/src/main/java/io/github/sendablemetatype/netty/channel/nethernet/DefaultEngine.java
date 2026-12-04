package io.github.sendablemetatype.netty.channel.nethernet;

import io.github.sendablemetatype.netty.channel.nethernet.engine.NetherNetEngine;
import io.github.sendablemetatype.netty.channel.nethernet.engine.EngineSelection;
import io.github.sendablemetatype.netty.channel.nethernet.engine.NativeEngines;

/**
 * The engine a server or client channel creates for itself when the caller
 * supplies none. The channel owns the result and closes it.
 */
final class DefaultEngine {

    private DefaultEngine() {
    }

    static NetherNetEngine create() {
        return NativeEngines.create(EngineSelection.AUTO);
    }
}
