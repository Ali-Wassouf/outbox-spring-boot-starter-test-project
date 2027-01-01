package space.aliwassouf.ledgerdemo.service.account;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "account_transaction")
public class AccountTransaction {

    @Id
    private UUID id;

    @Column(name = "account_id", nullable = false)
    private UUID accountId;

    @Enumerated(EnumType.STRING)
    @Column(name = "type", nullable = false, length = 20)
    private TransactionType type;

    @Column(name = "amount_cents", nullable = false)
    private long amountCents;

    @Column(name = "resulting_balance_cents", nullable = false)
    private long resultingBalanceCents;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    /** The account's event sequence number of this transaction's event (message contract). */
    @Column(name = "account_seq", updatable = false)
    private long accountSeq;

    protected AccountTransaction() {
    }

    public AccountTransaction(UUID id, UUID accountId, long accountSeq, TransactionType type, long amountCents,
            long resultingBalanceCents, Instant createdAt) {
        this.accountSeq = accountSeq;
        this.id = id;
        this.accountId = accountId;
        this.type = type;
        this.amountCents = amountCents;
        this.resultingBalanceCents = resultingBalanceCents;
        this.createdAt = createdAt;
    }

    public UUID getId() {
        return id;
    }

    public UUID getAccountId() {
        return accountId;
    }

    public TransactionType getType() {
        return type;
    }

    public long getAmountCents() {
        return amountCents;
    }

    public long getResultingBalanceCents() {
        return resultingBalanceCents;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public long getAccountSeq() {
        return accountSeq;
    }
}