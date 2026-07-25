package space.aliwassouf.ledgerdemo.consumer;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "received_event")
public class ReceivedEvent {

    @Id
    private UUID id;

    // DB-assigned (GENERATED ALWAYS AS IDENTITY), not the JPA @Id - read-only from Hibernate's
    // perspective, refreshed after insert.
    @Column(name = "arrival_seq", insertable = false, updatable = false)
    private Long arrivalSeq;

    @Column(name = "outbox_event_id", nullable = false, unique = true)
    private UUID outboxEventId;

    @Column(name = "account_id", nullable = false)
    private UUID accountId;

    @Column(name = "type", nullable = false, length = 20)
    private String type;

    @Column(name = "amount_cents", nullable = false)
    private long amountCents;

    @Column(name = "resulting_balance_cents", nullable = false)
    private long resultingBalanceCents;

    @Column(name = "sequence_number", nullable = false)
    private long sequenceNumber;

    @Column(name = "occurred_at", nullable = false)
    private Instant occurredAt;

    @Column(name = "received_at", nullable = false)
    private Instant receivedAt;

    protected ReceivedEvent() {
    }

    public ReceivedEvent(UUID id, UUID outboxEventId, UUID accountId, String type, long amountCents,
            long resultingBalanceCents, long sequenceNumber, Instant occurredAt, Instant receivedAt) {
        this.id = id;
        this.outboxEventId = outboxEventId;
        this.accountId = accountId;
        this.type = type;
        this.amountCents = amountCents;
        this.resultingBalanceCents = resultingBalanceCents;
        this.sequenceNumber = sequenceNumber;
        this.occurredAt = occurredAt;
        this.receivedAt = receivedAt;
    }

    public UUID getId() {
        return id;
    }

    public Long getArrivalSeq() {
        return arrivalSeq;
    }

    public UUID getOutboxEventId() {
        return outboxEventId;
    }

    public UUID getAccountId() {
        return accountId;
    }

    public String getType() {
        return type;
    }

    public long getAmountCents() {
        return amountCents;
    }

    public long getResultingBalanceCents() {
        return resultingBalanceCents;
    }

    public long getSequenceNumber() {
        return sequenceNumber;
    }

    public Instant getOccurredAt() {
        return occurredAt;
    }

    public Instant getReceivedAt() {
        return receivedAt;
    }
}
