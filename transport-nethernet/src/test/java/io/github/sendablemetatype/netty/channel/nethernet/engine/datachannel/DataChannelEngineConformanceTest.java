package io.github.sendablemetatype.netty.channel.nethernet.engine.datachannel;

import io.github.sendablemetatype.netty.channel.nethernet.engine.DataLink;
import io.github.sendablemetatype.netty.channel.nethernet.engine.EngineConformanceTest;
import io.github.sendablemetatype.netty.channel.nethernet.engine.NetherNetEngine;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import java.nio.ByteBuffer;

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
}
