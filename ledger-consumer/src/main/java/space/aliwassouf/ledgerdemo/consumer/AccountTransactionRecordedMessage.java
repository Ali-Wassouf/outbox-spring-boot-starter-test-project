package space.aliwassouf.ledgerdemo.consumer;

import java.time.Instant;
import java.util.UUID;

/**
 * This consumer's own copy of the message shape published to {@code account-events} - deliberately
 * not shared with the services' classes, matching a real cross-service Kafka contract where the
 * consumer only knows the wire format, not the producer's Java types. {@code transactionId},
 * {@code accountId} and {@code accountSeq} are the perf harness's message contract; every outbox
 * library under test delivers them in the payload. {@code accountSeq} is null only in messages
 * from before the contract.
 */
public record AccountTransactionRecordedMessage(
        UUID transactionId,
        UUID accountId,
        Long accountSeq,
        String type,
        long amountCents,
        long resultingBalanceCents,
        Instant occurredAt) {
}
