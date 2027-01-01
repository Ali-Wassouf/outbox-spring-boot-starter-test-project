package space.aliwassouf.ledgerdemo.service.account;

import java.time.Instant;
import java.util.UUID;

/**
 * The event, and the message contract of the perf harness (every outbox library must deliver it as
 * published, so the consumer can read the contract from the payload whatever the library):
 *
 * @param transactionId the business transaction id (account_transaction.id), so business commits,
 *                      outbox rows and consumer rows can be joined one to one (finding T4)
 * @param accountId     the aggregate
 * @param accountSeq    the account's gapless event sequence, assigned by the application in the same
 *                      transaction (account.event_seq), so order is judged without any library's
 *                      version column
 */
public record AccountTransactionRecordedPayload(
        UUID transactionId,
        UUID accountId,
        long accountSeq,
        TransactionType type,
        long amountCents,
        long resultingBalanceCents,
        Instant occurredAt) {
}
