package space.aliwassouf.ledgerdemo.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;

@Component
public class AccountEventListener {

    private static final Logger log = LoggerFactory.getLogger(AccountEventListener.class);

    private static final String OUTBOX_EVENT_ID_HEADER = "outbox_event_id";
    private static final String SEQUENCE_NUMBER_HEADER = "sequence_number";

    private final ReceivedEventRepository repository;
    private final ObjectMapper objectMapper;

    public AccountEventListener(ReceivedEventRepository repository, ObjectMapper objectMapper) {
        this.repository = repository;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(topics = "account-events", groupId = "ledger-consumer")
    public void onMessage(ConsumerRecord<String, String> record) {
        UUID outboxEventId = UUID.fromString(requireHeader(record, OUTBOX_EVENT_ID_HEADER));
        long sequenceNumber = Long.parseLong(requireHeader(record, SEQUENCE_NUMBER_HEADER));
        AccountTransactionRecordedMessage message =
                objectMapper.readValue(record.value(), AccountTransactionRecordedMessage.class);

        ReceivedEvent event = new ReceivedEvent(UUID.randomUUID(), outboxEventId, message.accountId(),
                message.type(), message.amountCents(), message.resultingBalanceCents(), sequenceNumber,
                message.occurredAt(), Instant.now());

        try {
            repository.saveAndFlush(event);
        } catch (DataIntegrityViolationException e) {
            // outbox_event_id's unique constraint rejected this - Kafka's own at-least-once
            // redelivery of a message we've already recorded, not a double-dispatch of the
            // underlying outbox event. Expected occasionally; log and move on rather than crash
            // the listener or retry indefinitely.
            log.info("Duplicate delivery of outbox_event_id={} rejected by unique constraint", outboxEventId);
        }
    }

    private String requireHeader(ConsumerRecord<String, String> record, String key) {
        Header header = record.headers().lastHeader(key);
        if (header == null) {
            throw new IllegalStateException("Missing required Kafka header: " + key);
        }
        return new String(header.value(), StandardCharsets.UTF_8);
    }
}