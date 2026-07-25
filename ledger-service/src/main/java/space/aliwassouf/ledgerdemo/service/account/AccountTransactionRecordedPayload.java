package space.aliwassouf.ledgerdemo.service.account;

import java.time.Instant;
import java.util.UUID;

public record AccountTransactionRecordedPayload(
        UUID accountId,
        TransactionType type,
        long amountCents,
        long resultingBalanceCents,
        Instant occurredAt) {
}