package space.aliwassouf.ledgerdemo.service.outbox;

import java.util.Map;
import java.util.UUID;

/** One record to send, plus the outbox identity the transport layers use for tracing and chaos. */
public record OutboundMessage(
        String topic,
        String key,
        String value,
        Map<String, String> headers,
        UUID eventId,
        String aggregateId,
        long aggregateVersion,
        String businessTxId,
        int attempt) {
}
