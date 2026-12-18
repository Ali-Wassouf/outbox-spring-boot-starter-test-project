package space.aliwassouf.ledgerdemo.service.account;

import java.time.Instant;
import java.util.UUID;

/**
 * @param transactionId the business transaction id (account_transaction.id), so business commits,
 *                      outbox rows and consumer rows can be joined one to one (finding T4)
 */
public record AccountTransactionRecordedPayload(
        UUID transactionId,
        UUID accountId,
        TransactionType type,
        long amountCents,
        long resultingBalanceCents,
        Instant occurredAt) {
}
