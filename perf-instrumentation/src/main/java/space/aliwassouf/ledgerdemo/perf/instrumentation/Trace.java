package space.aliwassouf.ledgerdemo.perf.instrumentation;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Static entry point for trace records, so code far from Spring wiring (transports, listeners)
 * can record without plumbing. All methods are no-ops until a {@link TraceWriter} is installed,
 * which only happens with {@code perf.trace.enabled=true}.
 *
 * <p>Phases: PUBLISH_COMMITTED, CLAIMED, HANDLER_START, DELIVERED, HANDLER_FAILED,
 * HANDLER_TIMEOUT, HANDLER_INTERRUPTED, HANDLER_HANG, LATE_SEND, MARK_PUBLISHED, MARK_RETRY,
 * MARK_FAILED, MARK_SKIPPED, REAPED, PARTITION_CHANGE, NODE, FAULT, CLOCK, RECEIVED, DUPLICATE,
 * GAP, DROPS.
 */
public final class Trace {

    private static volatile TraceWriter writer;
    private static volatile Sampling sampling = new Sampling(1.0);
    private static volatile String node = "unknown";

    private Trace() {
    }

    /**
     * The first writer installed wins: perf-embedded runs several application contexts in one JVM,
     * and they share one trace file. Their decorators label entries with their own node.
     */
    static synchronized void install(TraceWriter traceWriter, Sampling traceSampling, String nodeName) {
        if (writer == null) {
            writer = traceWriter;
            sampling = traceSampling;
            node = nodeName;
        }
    }

    static synchronized void uninstall(TraceWriter traceWriter) {
        if (writer == traceWriter) {
            writer = null;
        }
    }

    public static boolean enabled() {
        return writer != null;
    }

    public static String node() {
        return node;
    }

    /** True if every event of this account is traced. Uses the same hash as the runner. */
    public static boolean sampled(String accountId) {
        return writer != null && accountId != null && sampling.sampled(accountId);
    }

    public static long nowMicros() {
        Instant now = Instant.now();
        return now.getEpochSecond() * 1_000_000L + now.getNano() / 1_000;
    }

    /** Starts an entry; call {@link Entry#emit()} to queue it. */
    public static Entry entry(String phase) {
        return new Entry(phase);
    }

    public static final class Entry {
        private final Map<String, Object> fields = new LinkedHashMap<>();

        private Entry(String phase) {
            fields.put("t", nowMicros());
            fields.put("ph", phase);
            fields.put("node", node);
        }

        public Entry node(String nodeName) {
            if (nodeName != null) {
                fields.put("node", nodeName);
            }
            return this;
        }

        public Entry at(long epochMicros) {
            fields.put("t", epochMicros);
            return this;
        }

        public Entry id(Object eventId) {
            if (eventId != null) {
                fields.put("id", eventId.toString());
            }
            return this;
        }

        public Entry agg(String aggregateId) {
            if (aggregateId != null) {
                fields.put("agg", aggregateId);
            }
            return this;
        }

        public Entry version(long version) {
            fields.put("v", version);
            return this;
        }

        public Entry attempt(int attempt) {
            fields.put("att", attempt);
            return this;
        }

        public Entry batch(String batchId) {
            fields.put("batch", batchId);
            return this;
        }

        public Entry btx(Object businessTxId) {
            if (businessTxId != null) {
                fields.put("btx", businessTxId.toString());
            }
            return this;
        }

        public Entry put(String key, Object value) {
            if (value != null) {
                fields.put(key, value);
            }
            return this;
        }

        public void emit() {
            TraceWriter w = writer;
            if (w != null) {
                w.offer(fields);
            }
        }
    }
}
