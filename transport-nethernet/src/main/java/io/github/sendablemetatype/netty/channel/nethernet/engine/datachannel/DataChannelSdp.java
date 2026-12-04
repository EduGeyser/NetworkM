package io.github.sendablemetatype.netty.channel.nethernet.engine.datachannel;

import java.util.regex.Pattern;

final class DataChannelSdp {
    private static final Pattern IDENTITY = Pattern.compile("(?m)^a=identity:[^\\r\\n]*\\r?\\n?");
    private static final Pattern CANDIDATES = Pattern.compile("(?m)^a=(?:candidate:[^\\r\\n]*|end-of-candidates)\\r?\\n?");

    private DataChannelSdp() {
    }

    static String withoutIdentity(String sdp) {
        return IDENTITY.matcher(sdp).replaceAll("");
    }

    static String withoutCandidates(String sdp) {
        return CANDIDATES.matcher(sdp).replaceAll("");
    }

    static String withEndOfCandidates(String sdp) {
        if (sdp.lines().anyMatch(line -> line.equals("a=end-of-candidates"))) {
            return sdp;
        }
        return sdp + (sdp.endsWith("\n") ? "" : "\r\n") + "a=end-of-candidates\r\n";
    }

    static String candidateLine(String candidate) {
        return candidate.startsWith("a=") ? candidate.substring(2) : candidate;
    }
}
