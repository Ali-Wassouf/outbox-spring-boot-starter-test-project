package space.aliwassouf.ledgerdemo.service.perf;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import space.aliwassouf.outbox.core.admin.OutboxAdministration;
import space.aliwassouf.outbox.core.admin.RequeueFilter;
import space.aliwassouf.outbox.core.admin.RequeueResult;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

/**
 * L11 (S26): requeues FAILED events through the library's OutboxAdministration. Body
 * {@code {orderSafeOnly?, eventType?}}; response {@code {requeued, skippedOutOfOrder, skippedIds}}
 * (skippedIds capped at 100). This is the only ledger-service class that needs the L11 API.
 */
@RestController
@RequestMapping("/perf")
@ConditionalOnProperty(prefix = "perf", name = "enabled", havingValue = "true")
public class RequeueController {

    private final OutboxAdministration administration;

    public RequeueController(OutboxAdministration administration) {
        this.administration = administration;
    }

    public record RequeueRequest(Boolean orderSafeOnly, String eventType) {
    }

    @PostMapping("/requeue-failed")
    public Map<String, Object> requeueFailed(@RequestBody(required = false) RequeueRequest request) {
        RequeueFilter.Builder filter = RequeueFilter.builder();
        if (request != null && request.orderSafeOnly() != null) {
            filter.orderSafeOnly(request.orderSafeOnly());
        }
        if (request != null && request.eventType() != null) {
            filter.eventType(request.eventType());
        }
        long start = System.nanoTime();
        RequeueResult result = administration.requeueFailed(filter.build());
        Map<String, Object> response = new LinkedHashMap<>();
        response.put("requeued", result.requeued());
        response.put("skippedOutOfOrder", result.skippedOutOfOrder().size());
        response.put("skippedIds", result.skippedOutOfOrder().stream().limit(100).map(UUID::toString).toList());
        response.put("durationMs", (System.nanoTime() - start) / 1_000_000);
        return response;
    }
}
