package space.aliwassouf.ledgerdemo.service.account;

/**
 * The one thing a system under test implements for the ledger: hand an event to its outbox library,
 * inside the business transaction that is running when {@link AccountService} calls it. The event
 * carries the message contract every library must deliver to the consumer unchanged, in the payload:
 * {@code transactionId} (business_tx_id), {@code accountId} and {@code accountSeq}.
 *
 * <p>Each {@code ledger-sut-<library>} module has one implementation. The application class of a
 * system under test lives in {@code space.aliwassouf.ledgerdemo.service}, so it scans this package.
 */
public interface OutboxPort {

    /** Aggregate type and event type, for libraries that ask for them. */
    String AGGREGATE_TYPE = "Account";
    String EVENT_TYPE = "AccountTransactionRecorded";

    void publish(AccountTransactionRecordedPayload event);
}
