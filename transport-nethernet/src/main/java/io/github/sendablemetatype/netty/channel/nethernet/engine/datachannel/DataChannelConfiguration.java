package io.github.sendablemetatype.netty.channel.nethernet.engine.datachannel;

import io.github.sendablemetatype.netty.channel.nethernet.NetherNetConstants;
import io.github.sendablemetatype.netty.channel.nethernet.engine.CandidatePolicy;
import io.github.sendablemetatype.netty.channel.nethernet.engine.DtlsIdentity;
import io.github.sendablemetatype.netty.channel.nethernet.engine.IceServer;
import io.github.sendablemetatype.netty.channel.nethernet.engine.PeerConfig;
import io.github.sendablemetatype.netty.channel.nethernet.engine.TransportMetrics;
import io.github.sendablemetatype.netty.channel.nethernet.engine.TransportPath;
import io.github.sendablemetatype.netty.channel.nethernet.engine.TransportPath.CandidateType;
import tel.schich.libdatachannel.CandidatePair;
import tel.schich.libdatachannel.PeerConnection;
import tel.schich.libdatachannel.PeerConnectionConfiguration;

import java.net.URI;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.Executor;

final class DataChannelConfiguration {
    private DataChannelConfiguration() {
    }

    static PeerConnection createPeer(PeerConfig config, Executor callbackExecutor) {
        CandidatePolicy candidates = config.candidates();
        PeerConnectionConfiguration nativeConfig = PeerConnectionConfiguration.DEFAULT
                .withDisableAutoNegotiation(true)
                .withMaxMessageSize(NetherNetConstants.MAX_OUTBOUND_MESSAGE_SIZE)
                .withIceServers(iceServers(config.iceServers()))
                .withCandidateAddresses(candidates.ipv6(), candidates.addresses());
        if (config.endpoint() != null) {
            if (!(config.endpoint() instanceof DataChannelIceEndpoint endpoint)) {
                throw new IllegalArgumentException("The ICE endpoint belongs to another engine");
            }
            nativeConfig = endpoint.configurePeer(nativeConfig, config);
        } else {
            if (candidates.addresses().size() == 1) {
                nativeConfig = nativeConfig.withBindAddress(candidates.addresses().getFirst());
            }
            if (candidates.ports() != null) {
                nativeConfig = nativeConfig.withPortRangeBegin(candidates.ports().min())
                        .withPortRangeEnd(candidates.ports().max());
            }
        }
        DtlsIdentity identity = config.identity();
        return identity == null ? PeerConnection.createPeer(nativeConfig, callbackExecutor)
                : PeerConnection.createPeerWithPem(nativeConfig, callbackExecutor,
                        identity.certificatePem(), identity.privateKeyPem());
    }

    static List<URI> iceServers(List<IceServer> servers) {
        return servers.stream().flatMap(server -> server.urls().stream().map(url -> iceServer(server, url))).toList();
    }

    private static URI iceServer(IceServer server, String url) {
        int separator = url.indexOf(':');
        if (separator <= 0) {
            throw new IllegalArgumentException("An ICE server URL needs a scheme");
        }
        String scheme = url.substring(0, separator).toLowerCase(Locale.ROOT);
        boolean turn = scheme.equals("turn") || scheme.equals("turns");
        if (!turn && !scheme.equals("stun") && !scheme.equals("stuns")) {
            throw new IllegalArgumentException("Unsupported ICE server scheme");
        }
        int authority = url.startsWith("//", separator + 1) ? separator + 3 : separator + 1;
        String suffix = url.substring(authority);
        if (turn && server.username() != null && server.credential() != null) {
            int at = suffix.indexOf('@');
            suffix = encode(server.username()) + ":" + encode(server.credential()) + "@" + suffix.substring(at + 1);
        }
        try {
            return URI.create(scheme + ":" + suffix);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Invalid ICE server URL");
        }
    }

    private static String encode(String credential) {
        return URLEncoder.encode(credential, StandardCharsets.UTF_8).replace("+", "%20");
    }

    static TransportPath path(CandidatePair pair) {
        return pair == null ? null : new TransportPath(pair.local(), candidateType(pair.localType()),
                pair.remote(), candidateType(pair.remoteType()));
    }

    private static CandidateType candidateType(String name) {
        return name == null ? CandidateType.UNKNOWN : CandidateType.fromSdpName(name);
    }

    static TransportMetrics metrics(PeerConnection peer) {
        return new TransportMetrics(peer.iceRtt(), peer.sctpStats().map(stats -> new TransportMetrics.Sctp(
                stats.rtt(), stats.congestionWindow(), stats.unackedChunks(), stats.peerReceiveWindow(),
                stats.packetsSent(), stats.messagesSent(), stats.packetsRetransmitted(), stats.bytesRetransmitted(),
                stats.packetsReceived(), stats.messagesReceived())));
    }
}
