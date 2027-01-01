package space.aliwassouf.ledgerdemo.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/**
 * Reads the message contract (business_tx_id, account_id, account_seq) from the payload, so it works
 * with any outbox library; the outbox_event_id and aggregate_version headers are recorded when the
 * library sends them. Batch listener (finding T11): one database transaction per poll instead of a flush per message,
 * with {@code concurrency} listener threads (one per topic partition by default). Records are keyed
 * by account, so one account's records are always handled by one thread, in partition order.
 */
@Component
public class AccountEventListener {

    static final String OUTBOX_EVENT_ID_HEADER = "outbox_event_id";
    static final String AGGREGATE_VERSION_HEADER = "aggregate_version";
    static final String BUSINESS_TX_ID_HEADER = "business_tx_id";
    static final String SEQUENCE_NUMBER_HEADER = "sequence_number";

    private final ReceivedEventStore store;
    private final ObjectMapper objectMapper;

    public AccountEventListener(ReceivedEventStore store, ObjectMapper objectMapper) {
        this.store = store;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(topics = "account-events", groupId = "ledger-consumer", batch = "true")
    public void onMessages(List<ConsumerRecord<String, String>> records) {
        Instant receivedAt = Instant.now();
        List<ReceivedEventStore.Delivery> deliveries = new ArrayList<>(records.size());
        for (ConsumerRecord<String, String> record : records) {
            AccountTransactionRecordedMessage message =
                    objectMapper.readValue(record.value(), AccountTransactionRecordedMessage.class);
            String btxHeader = optionalHeader(record, BUSINESS_TX_ID_HEADER);
            String sequence = optionalHeader(record, SEQUENCE_NUMBER_HEADER);
            String eventId = optionalHeader(record, OUTBOX_EVENT_ID_HEADER);
            String version = optionalHeader(record, AGGREGATE_VERSION_HEADER);
            deliveries.add(new ReceivedEventStore.Delivery(
                    eventId == null ? null : UUID.fromString(eventId),
                    message.transactionId() != null ? message.transactionId()
                            : btxHeader == null ? null : UUID.fromString(btxHeader),
                    message.accountId(),
                    accountSeq(message, version),
                    version == null ? null : Long.parseLong(version),
                    sequence == null ? null : Long.parseLong(sequence),
                    message.type(), message.amountCents(), message.resultingBalanceCents(), message.occurredAt(),
                    record.timestamp() > 0 ? Instant.ofEpochMilli(record.timestamp()) : null,
                    receivedAt, record.partition(), record.offset()));
        }
        store.record(deliveries);
    }

    /**
     * The contract's account_seq from the payload. Without it (a message from before the contract),
     * this library's aggregate_version header stands in: the two are assigned under the same lock.
     */
    static long accountSeq(AccountTransactionRecordedMessage message, String versionHeader) {
        if (message.accountSeq() != null) {
            return message.accountSeq();
        }
        if (versionHeader != null) {
            return Long.parseLong(versionHeader);
        }
        throw new IllegalStateException("message for account " + message.accountId()
                + " has no accountSeq in its payload (message contract) and no aggregate_version header");
    }

    private static String optionalHeader(ConsumerRecord<String, String> record, String key) {
        Header header = record.headers().lastHeader(key);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }

}
