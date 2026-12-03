package io.github.sendablemetatype.netty.channel.nethernet.engine;

import java.util.concurrent.TimeUnit;

/** Run in a fresh JVM whose classpath contains precisely the native providers under test. */
public final class NativeSelectionProbe {
    public static void main(String[] args) throws Exception {
        NetherNetEngine engine;
        try {
            engine = NativeEngines.create(EngineSelection.AUTO);
        } catch (LinkageError error) {
            if (args[0].equals("unavailable") && error.getCause() != null && error.getSuppressed().length == 1) {
                return;
            }
            throw error;
        }
        try {
            if (!engine.getClass().getSimpleName().equals(args[0])) {
                throw new AssertionError("Expected " + args[0] + ", selected " + engine.getClass().getName());
            }
        } finally {
            engine.close().toCompletableFuture().get(10, TimeUnit.SECONDS);
        }
    }

    private NativeSelectionProbe() {
    }
}
