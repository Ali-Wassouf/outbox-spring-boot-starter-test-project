package space.aliwassouf.ledgerdemo.perf.instrumentation;

import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** What the tracer knows about each claimed row, so id-only repository calls can be labeled. */
final class ClaimRegistry {

    record Meta(String aggregateId, long version, String btx, String batch, boolean sampled) {
    }

    private static final Pattern BTX = Pattern.compile("\"business_tx_id\"\\s*:\\s*\"([^\"]+)\"");
    static final Map<UUID, Meta> CLAIMED = new ConcurrentHashMap<>();

    private ClaimRegistry() {
    }

    static String btxFromHeaders(String headersJson) {
        if (headersJson == null) {
            return null;
        }
        Matcher m = BTX.matcher(headersJson);
        return m.find() ? m.group(1) : null;
    }

    static Meta get(UUID id) {
        return CLAIMED.get(id);
    }
}
