package io.github.sendablemetatype.netty.channel.nethernet.engine.datachannel;

import io.github.sendablemetatype.netty.channel.nethernet.engine.IceEndpoint;
import io.github.sendablemetatype.netty.channel.nethernet.engine.PeerConfig;
import tel.schich.libdatachannel.PeerConnectionConfiguration;

interface DataChannelIceEndpoint extends IceEndpoint {
    PeerConnectionConfiguration configurePeer(PeerConnectionConfiguration configuration, PeerConfig config);
}
