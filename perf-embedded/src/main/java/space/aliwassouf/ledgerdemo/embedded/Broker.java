package space.aliwassouf.ledgerdemo.embedded;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ConcurrentLinkedQueue;

/**
 * The in-memory downstream: every handler run (with exact start and end) and every delivery.
 * Shared by all instances, which is what lets C4 see overlapping runs exactly.
 */
final class Broker {

    /** Epoch microseconds of {@link System#nanoTime()} zero, so all times are host epoch µs. */
    static final long EPOCH_OFFSET_US = System.currentTimeMillis() * 1000 - System.nanoTime() / 1000;

    static final ConcurrentLinkedQueue<Attempt> ATTEMPTS = new ConcurrentLinkedQueue<>();
    static final ConcurrentLinkedQueue<Delivery> DELIVERIES = new ConcurrentLinkedQueue<>();

    private Broker() {
    }

    static long nowUs() {
        return EPOCH_OFFSET_US + System.nanoTime() / 1000;
    }

    /** One handler run. Mutable: the end and outcome are set when the run returns. */
    static final class Attempt {
        final String eventId;
        final String agg;
        final long version;
        final String node;
        final int attemptsBefore;
        final String txId;
        final long startUs;
        volatile long endUs;
        volatile String outcome = "RUNNING";
        volatile boolean hang;
        volatile boolean ignoresInterrupt;
        volatile boolean interrupted;

        Attempt(String eventId, String agg, long version, String node, int attemptsBefore, String txId, long startUs) {
            this.eventId = eventId;
            this.agg = agg;
            this.version = version;
            this.node = node;
            this.attemptsBefore = attemptsBefore;
            this.txId = txId;
            this.startUs = startUs;
        }
    }

    record Delivery(String eventId, String agg, long version, String txId, String node, long tUs, long attemptStartUs,
            boolean late) {
    }

    static List<Attempt> attempts() {
        return new CopyOnWriteArrayList<>(ATTEMPTS);
    }
}
