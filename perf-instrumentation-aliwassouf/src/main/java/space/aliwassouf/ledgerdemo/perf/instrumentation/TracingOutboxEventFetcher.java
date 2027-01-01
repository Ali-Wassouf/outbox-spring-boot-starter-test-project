package space.aliwassouf.ledgerdemo.perf.instrumentation;

import space.aliwassouf.outbox.core.model.OutboxEvent;
import space.aliwassouf.outbox.core.relay.OutboxEventFetcher;

import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Records one CLAIM_BATCH line per poll (size and claim-query time, always) and a CLAIMED line
 * per row of a sampled account.
 */
public class TracingOutboxEventFetcher implements OutboxEventFetcher {

    private final OutboxEventFetcher delegate;
    private final AtomicLong batches = new AtomicLong();
    private final String node;

    public TracingOutboxEventFetcher(OutboxEventFetcher delegate, String node) {
        this.delegate = delegate;
        this.node = node;
    }

    @Override
    public List<OutboxEvent> fetchBatch(int batchSize) {
        long start = System.nanoTime();
        List<OutboxEvent> batch = delegate.fetchBatch(batchSize);
        long micros = (System.nanoTime() - start) / 1_000;
        String batchId = node + "-b" + batches.incrementAndGet();
        if (!batch.isEmpty()) {
            Trace.entry("CLAIM_BATCH").node(node).batch(batchId).put("size", batch.size()).put("max", batchSize)
                    .put("dur", micros).emit();
        }
        for (OutboxEvent e : batch) {
            String btx = ClaimRegistry.btxFromHeaders(e.getHeaders());
            boolean sampled = Trace.sampled(e.getAggregateId());
            ClaimRegistry.CLAIMED.put(e.getId(),
                    new ClaimRegistry.Meta(e.getAggregateId(), e.getAggregateVersion(), btx, batchId, sampled));
            if (sampled) {
                Trace.entry("CLAIMED").node(node).id(e.getId()).agg(e.getAggregateId()).version(e.getAggregateVersion())
                        .attempt(e.getAttempts() + 1).batch(batchId).btx(btx).emit();
            }
        }
        return batch;
    }
}
