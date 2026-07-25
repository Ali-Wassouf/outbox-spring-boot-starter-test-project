package space.aliwassouf.ledgerdemo.service.debug;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import space.aliwassouf.outbox.core.partition.PartitionAssignmentCalculator;
import space.aliwassouf.outbox.core.partition.PartitionRange;
import space.aliwassouf.outbox.core.partition.RelayInstanceRegistrar;

/**
 * Exposes this instance's live partition assignment for the M6 verification scripts - query it
 * per-container (docker exec, not through nginx's round-robin) to confirm the 10 instances' ranges
 * are disjoint and cover [0, partitionCount).
 */
@RestController
@ConditionalOnProperty(prefix = "outbox.relay.partitioning", name = "enabled", havingValue = "true")
public class PartitionDebugController {

    private final RelayInstanceRegistrar registrar;
    private final PartitionAssignmentCalculator calculator;

    public PartitionDebugController(RelayInstanceRegistrar registrar, PartitionAssignmentCalculator calculator) {
        this.registrar = registrar;
        this.calculator = calculator;
    }

    @GetMapping("/debug/partition")
    public PartitionDebugResponse partition() {
        PartitionRange range = calculator.currentRange();
        if (range.isEmpty()) {
            return new PartitionDebugResponse(registrar.instanceId(), null, null, true);
        }
        return new PartitionDebugResponse(registrar.instanceId(), range.start(), range.end(), false);
    }

    public record PartitionDebugResponse(String instanceId, Integer start, Integer end, boolean empty) {
    }
}
