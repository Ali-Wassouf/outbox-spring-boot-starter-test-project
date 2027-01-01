package space.aliwassouf.ledgerdemo.service.account;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "account")
public class Account {

    @Id
    private UUID id;

    @Column(name = "owner_name", nullable = false)
    private String ownerName;

    @Column(name = "balance_cents", nullable = false)
    private long balanceCents;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    /** The last account_seq given to one of this account's events (message contract). */
    @Column(name = "event_seq", nullable = false)
    private long eventSeq;

    protected Account() {
    }

    public Account(UUID id, String ownerName, long balanceCents, Instant createdAt, Instant updatedAt) {
        this.id = id;
        this.ownerName = ownerName;
        this.balanceCents = balanceCents;
        this.createdAt = createdAt;
        this.updatedAt = updatedAt;
    }

    public UUID getId() {
        return id;
    }

    public String getOwnerName() {
        return ownerName;
    }

    public long getBalanceCents() {
        return balanceCents;
    }

    public void setBalanceCents(long balanceCents) {
        this.balanceCents = balanceCents;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public Instant getUpdatedAt() {
        return updatedAt;
    }

    public void setUpdatedAt(Instant updatedAt) {
        this.updatedAt = updatedAt;
    }

    public long getEventSeq() {
        return eventSeq;
    }

    /** The next account_seq; only under this account's row lock, so the sequence has no gaps or repeats. */
    public long nextEventSeq() {
        return ++eventSeq;
    }
}
