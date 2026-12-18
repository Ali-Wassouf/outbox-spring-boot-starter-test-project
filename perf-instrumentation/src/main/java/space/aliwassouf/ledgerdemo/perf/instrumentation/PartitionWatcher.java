package space.aliwassouf.ledgerdemo.perf.instrumentation;

import space.aliwassouf.outbox.core.partition.PartitionAssignmentCalculator;
import space.aliwassouf.outbox.core.partition.PartitionRange;
import space.aliwassouf.outbox.core.partition.RelayInstanceRegistrar;

import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Records the relay instance id once (NODE line, maps locked_by to this node) and a
 * PARTITION_CHANGE line whenever this instance's range changes. Polls every 250ms instead of
 * wrapping {@code refresh()}: the calculator is a concrete class the starter constructs itself.
 */
final class PartitionWatcher implements AutoCloseable {

    private final ScheduledExecutorService executor =
            Executors.newSingleThreadScheduledExecutor(Thread.ofPlatform().daemon().name("perf-partitions").factory());
    private volatile String last = "";
    private final String node;

    PartitionWatcher(PartitionAssignmentCalculator calculator, RelayInstanceRegistrar registrar, String node) {
        this.node = node;
        if (registrar != null) {
            Trace.entry("NODE").node(node).put("event", "INSTANCE").put("instanceId", registrar.instanceId()).emit();
        }
        if (calculator != null) {
            executor.scheduleWithFixedDelay(() -> check(calculator), 0, 250, TimeUnit.MILLISECONDS);
        }
    }

    private void check(PartitionAssignmentCalculator calculator) {
        PartitionRange range = calculator.currentRange();
        String now = range.isEmpty() ? "empty" : range.start() + "-" + range.end();
        if (!Objects.equals(now, last)) {
            last = now;
            Trace.Entry entry = Trace.entry("PARTITION_CHANGE").node(node).put("empty", range.isEmpty());
            if (!range.isEmpty()) {
                entry.put("start", range.start()).put("end", range.end());
            }
            entry.emit();
        }
    }

    @Override
    public void close() {
        executor.shutdownNow();
    }
}
