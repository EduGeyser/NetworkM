package io.github.sendablemetatype.netty.channel.nethernet.engine.datachannel;

import io.github.sendablemetatype.netty.channel.nethernet.engine.DataLink;
import io.github.sendablemetatype.netty.channel.nethernet.engine.EngineConformanceTest;
import io.github.sendablemetatype.netty.channel.nethernet.engine.NetherNetEngine;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import java.lang.management.BufferPoolMXBean;
import java.lang.management.ManagementFactory;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.logging.SimpleFormatter;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@EnabledIfSystemProperty(named = "datachannel.nativeTests", matches = "true")
class DataChannelEngineConformanceTest extends EngineConformanceTest {

    @Override
    protected NetherNetEngine newEngine() {
        return new DataChannelEngine();
    }

    @Override
    protected boolean realNetwork() {
        return true;
    }

    @Override
    protected void sendText(DataLink link, byte[] message) {
        ((DataChannelLink) link).channel().sendTextMessage(ByteBuffer.allocateDirect(message.length).put(message).flip());
    }

    @Test
    void busyPeersQueueBehindALimitedNumberOfWorkers() throws Exception {
        var release = new CompletableFuture<Void>();
        var started = new CountDownLatch(9);
        var finished = new CountDownLatch(24);
        try {
            for (int i = 0; i < 24; i++) {
                DataChannelPeer peer = (DataChannelPeer) newAnswerer();
                assertTrue(peer.submit(() -> {
                    started.countDown();
                    release.join();
                    finished.countDown();
                }));
            }
            assertFalse(started.await(1, TimeUnit.SECONDS), "more than eight peers occupied threads");
        } finally {
            release.complete(null);
        }
        assertTrue(finished.await(5, TimeUnit.SECONDS), "queued peers did not resume");
    }

    @Test
    void queuedPeerGetsATurnBeforeBusyPeersFinishTheirBacklogs() throws Exception {
        var release = new CompletableFuture<Void>();
        var drained = new AtomicInteger();
        var observed = new CompletableFuture<Integer>();
        try {
            for (int i = 0; i < 8; i++) {
                DataChannelPeer busy = (DataChannelPeer) newAnswerer();
                busy.submit(release::join);
                for (int j = 0; j < 512; j++) {
                    busy.submit(() -> {});
                }
                busy.submit(drained::incrementAndGet);
            }
            ((DataChannelPeer) newAnswerer()).submit(() -> observed.complete(drained.get()));
        } finally {
            release.complete(null);
        }
        assertEquals(0, observed.get(5, TimeUnit.SECONDS));
    }

    @Test
    void pendingMessagesShareDirectMemoryAllocations() throws Exception {
        DataLink link = connectedReliableLink();
        var direct = ManagementFactory.getPlatformMXBeans(BufferPoolMXBean.class).stream()
                .filter(pool -> pool.getName().equals("direct")).findFirst().orElseThrow();
        var completions = new ArrayList<CompletableFuture<Void>>();
        var release = new CompletableFuture<Void>();
        var started = new CompletableFuture<Void>();
        link.send(ByteBuffer.wrap(new byte[]{0}), error -> {
            started.complete(null);
            release.join();
        });
        try {
            started.get(5, TimeUnit.SECONDS);
            long before = direct.getCount();
            var input = ByteBuffer.wrap(new byte[256]).position(3).limit(101).asReadOnlyBuffer();
            for (int i = 0; i < 64; i++) {
                var sent = new CompletableFuture<Void>();
                completions.add(sent);
                link.send(input, error -> {
                    if (error == null) {
                        sent.complete(null);
                    } else {
                        sent.completeExceptionally(error);
                    }
                });
            }
            assertEquals(3, input.position());
            assertTrue(link.queuedBytes() >= 64L * 98);
            assertTrue(direct.getCount() - before < 64, "each queued message allocated native memory");
        } finally {
            release.complete(null);
        }
        CompletableFuture.allOf(completions.toArray(CompletableFuture[]::new)).get(5, TimeUnit.SECONDS);
    }

    @Test
    void rejectedDescriptionLogsTheNativeExceptionTypeWithoutTheDescription() throws Exception {
        Logger logger = Logger.getLogger(DataChannelPeer.class.getName());
        var records = new ConcurrentLinkedQueue<LogRecord>();
        var handler = new Handler() {
            @Override
            public void publish(LogRecord record) {
                records.add(record);
            }

            @Override
            public void flush() {}

            @Override
            public void close() {}
        };
        Level previous = logger.getLevel();
        logger.addHandler(handler);
        logger.setLevel(Level.ALL);
        String secret = "private-test-ice-password";
        try {
            assertThrows(ExecutionException.class, () -> newAnswerer().answer(secret)
                    .toCompletableFuture().get(5, TimeUnit.SECONDS));
        } finally {
            logger.setLevel(previous);
            logger.removeHandler(handler);
            handler.close();
        }
        var formatter = new SimpleFormatter();
        assertTrue(records.stream().anyMatch(record -> record.getLevel().equals(Level.FINE)
                && formatter.format(record).contains("tel.schich.libdatachannel.exception.")));
        for (LogRecord record : records) {
            assertNull(record.getThrown());
            assertFalse(formatter.format(record).contains(secret));
        }
    }
}
