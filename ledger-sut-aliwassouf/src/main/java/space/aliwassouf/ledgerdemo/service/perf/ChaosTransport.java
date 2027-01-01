package space.aliwassouf.ledgerdemo.service.perf;

import space.aliwassouf.ledgerdemo.perf.instrumentation.Trace;
import space.aliwassouf.ledgerdemo.service.outbox.OutboundMessage;
import space.aliwassouf.ledgerdemo.service.outbox.Transport;

import java.util.concurrent.ThreadLocalRandom;

/**
 * Wraps the real transport with the faults in {@link ChaosSettings}. Sleeps are interruptible
 * (so the relay's handler timeout and shutdown work as with a real slow transport), except for
 * the share of hangs configured to ignore interrupts: those finish their sleep and then send
 * late, recorded as LATE_SEND.
 */
public class ChaosTransport implements Transport {

    private final Transport delegate;
    private final ChaosControl control;

    public ChaosTransport(Transport delegate, ChaosControl control) {
        this.delegate = delegate;
        this.control = control;
    }

    @Override
    public void send(OutboundMessage message) throws Exception {
        ChaosSettings s = control.settings();
        ThreadLocalRandom random = ThreadLocalRandom.current();

        if (s.poisoned(message.businessTxId())) {
            throw new ChaosException("poison");
        }
        if (s.transientFailureRate() > 0 && random.nextDouble() < s.transientFailureRate()) {
            throw new ChaosException("transient");
        }

        double slowdown = control.activeSlowdown();
        if (s.latencyMedianMs() > 0) {
            Thread.sleep(Math.round(sampleLatencyMs(s, random) * slowdown));
        }

        if (s.hangRate() > 0 && random.nextDouble() < s.hangRate()) {
            boolean ignoreInterrupts = random.nextDouble() < s.hangIgnoreInterruptShare();
            Trace.entry("HANDLER_HANG").id(message.eventId()).agg(message.aggregateId())
                    .version(message.aggregateVersion()).btx(message.businessTxId()).attempt(message.attempt())
                    .put("ignoresInterrupt", ignoreInterrupts).put("ms", s.hangMs()).emit();
            if (ignoreInterrupts) {
                sleepIgnoringInterrupts(s.hangMs());
                Trace.entry("LATE_SEND").id(message.eventId()).agg(message.aggregateId())
                        .version(message.aggregateVersion()).btx(message.businessTxId()).emit();
            } else {
                Thread.sleep(s.hangMs());
            }
        }

        long start = System.nanoTime();
        delegate.send(message);
        if (slowdown > 1) {
            long realMs = (System.nanoTime() - start) / 1_000_000;
            Thread.sleep(Math.round(realMs * (slowdown - 1)));
        }

        if (s.ackSlowMs() > 0 && random.nextDouble() < s.ackSlowRate()) {
            Thread.sleep(s.ackSlowMs());
        }
    }

    private static double sampleLatencyMs(ChaosSettings s, ThreadLocalRandom random) {
        double median = s.latencyMedianMs();
        double p99 = Math.max(s.latencyP99Ms(), median);
        if (p99 == median) {
            return median;
        }
        double sigma = Math.log(p99 / median) / 2.326;
        return Math.exp(Math.log(median) + sigma * random.nextGaussian());
    }

    private static void sleepIgnoringInterrupts(long ms) {
        long deadline = System.nanoTime() + ms * 1_000_000;
        boolean interrupted = false;
        while (true) {
            long left = deadline - System.nanoTime();
            if (left <= 0) {
                break;
            }
            try {
                Thread.sleep(left / 1_000_000, (int) (left % 1_000_000));
            } catch (InterruptedException e) {
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
            Thread.interrupted(); // the late send must still go out, as a real stuck client's would
        }
    }
}
