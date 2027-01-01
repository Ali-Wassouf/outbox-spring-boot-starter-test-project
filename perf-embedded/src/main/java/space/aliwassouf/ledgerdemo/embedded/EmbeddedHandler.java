package space.aliwassouf.ledgerdemo.embedded;

import space.aliwassouf.outbox.core.handler.EventHandler;
import space.aliwassouf.outbox.core.handler.OutboxEventMetadata;

import java.time.Duration;
import java.util.concurrent.ThreadLocalRandom;

/**
 * The handler every instance registers. It follows ChaosTransport's order: poison, transient
 * failure, latency (with slowdown), hang (optionally ignoring interrupts, then a late send),
 * then the delivery.
 */
final class EmbeddedHandler implements EventHandler<Payload> {

    static final String EVENT_TYPE = "AccountTransactionRecorded";

    private final String node;
    private final long timeoutUs;

    EmbeddedHandler(String node, Duration handlerTimeout) {
        this.node = node;
        this.timeoutUs = handlerTimeout.toNanos() / 1000;
    }

    @Override
    public String eventType() {
        return EVENT_TYPE;
    }

    @Override
    public Class<Payload> payloadType() {
        return Payload.class;
    }

    @Override
    public void handle(Payload payload, OutboxEventMetadata metadata) throws Exception {
        Broker.Attempt a = new Broker.Attempt(metadata.id().toString(), metadata.aggregateId(),
                metadata.aggregateVersion(), node, metadata.attempts(), payload.txId(), Broker.nowUs());
        Broker.ATTEMPTS.add(a);
        ThreadLocalRandom random = ThreadLocalRandom.current();
        try {
            if (Chaos.poisoned(payload.txId())) {
                throw new IllegalStateException("poison transaction " + payload.txId());
            }
            if (random.nextDouble() < Chaos.transientFailureRate) {
                throw new IllegalStateException("transient downstream failure");
            }
            sleepMicros(Chaos.latencyMicros());
            if (random.nextDouble() < Chaos.hangRate) {
                a.hang = true;
                a.ignoresInterrupt = random.nextDouble() < Chaos.hangIgnoreInterruptShare;
                if (a.ignoresInterrupt) {
                    sleepIgnoringInterrupts(a, Chaos.hangMs);
                } else {
                    Thread.sleep(Chaos.hangMs);
                }
            }
            long now = Broker.nowUs();
            Broker.DELIVERIES.add(new Broker.Delivery(a.eventId, a.agg, a.version, a.txId, node, now, a.startUs,
                    now - a.startUs > timeoutUs));
            a.outcome = "DELIVERED";
            if (a.interrupted) {
                Thread.currentThread().interrupt();
            }
        } catch (InterruptedException e) {
            a.outcome = "INTERRUPTED";
            a.interrupted = true;
            Thread.currentThread().interrupt();
            throw e;
        } catch (Exception e) {
            a.outcome = "FAILED";
            throw e;
        } finally {
            a.endUs = Broker.nowUs();
        }
    }

    private static void sleepMicros(long us) throws InterruptedException {
        if (us > 0) {
            Thread.sleep(us / 1000, (int) (us % 1000) * 1000);
        }
    }

    private static void sleepIgnoringInterrupts(Broker.Attempt a, long ms) {
        long end = System.nanoTime() + ms * 1_000_000;
        while (System.nanoTime() < end) {
            try {
                Thread.sleep(Math.max(1, (end - System.nanoTime()) / 1_000_000));
            } catch (InterruptedException e) {
                a.interrupted = true;
            }
        }
    }
}
