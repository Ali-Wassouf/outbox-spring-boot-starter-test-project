package space.aliwassouf.ledgerdemo.consumer;

import java.time.Instant;
import java.util.UUID;

/**
 * This consumer's own copy of the message shape published to {@code account-events} - deliberately
 * not shared with ledger-service's classes, matching a real cross-service Kafka contract where the
 * consumer only knows the wire format, not the producer's Java types.
 */
public record AccountTransactionRecordedMessage(
        UUID transactionId,
        UUID accountId,
        String type,
        long amountCents,
        long resultingBalanceCents,
        Instant occurredAt) {
}
