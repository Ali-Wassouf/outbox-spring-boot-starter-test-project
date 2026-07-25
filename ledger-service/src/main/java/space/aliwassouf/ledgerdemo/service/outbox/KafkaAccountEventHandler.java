package space.aliwassouf.ledgerdemo.service.outbox;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import space.aliwassouf.ledgerdemo.service.account.AccountTransactionRecordedPayload;
import space.aliwassouf.outbox.core.handler.EventHandler;
import space.aliwassouf.outbox.core.handler.OutboxEventMetadata;
import tools.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;

@Component
public class KafkaAccountEventHandler implements EventHandler<AccountTransactionRecordedPayload> {

    static final String TOPIC = "account-events";
    static final String OUTBOX_EVENT_ID_HEADER = "outbox_event_id";
    static final String SEQUENCE_NUMBER_HEADER = "sequence_number";

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;

    public KafkaAccountEventHandler(KafkaTemplate<String, String> kafkaTemplate, ObjectMapper objectMapper) {
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
    }

    @Override
    public String eventType() {
        return "AccountTransactionRecorded";
    }

    @Override
    public Class<AccountTransactionRecordedPayload> payloadType() {
        return AccountTransactionRecordedPayload.class;
    }

    @Override
    public void handle(AccountTransactionRecordedPayload payload, OutboxEventMetadata metadata) throws Exception {
        // Serialized manually with Jackson 3 rather than Spring Kafka's own JsonSerializer: that
        // class is still hard-compiled against Jackson 2 (com.fasterxml.jackson.databind), and
        // this project has no other reason to carry Jackson 2 now that the library itself is
        // Jackson-3-only - see lib-feedback.md.
        String json = objectMapper.writeValueAsString(payload);
        // Keyed by accountId so Kafka's own partitioning preserves per-account order - the
        // consumer still has to rely on the sequence_number header for gap/reorder detection,
        // per the library's documented ordering guidance.
        ProducerRecord<String, String> record = new ProducerRecord<>(TOPIC, payload.accountId().toString(), json);
        // outbox_event_id is the consumer-side dedupe key (globally unique per outbox row,
        // independent of any assumption about how the table generates sequence_number).
        record.headers().add(OUTBOX_EVENT_ID_HEADER,
                metadata.id().toString().getBytes(StandardCharsets.UTF_8));
        record.headers().add(SEQUENCE_NUMBER_HEADER,
                String.valueOf(metadata.sequenceNumber()).getBytes(StandardCharsets.UTF_8));
        // Block for the broker ack so the relay only marks this outbox row PUBLISHED once Kafka
        // has actually confirmed receipt, not just once the send was enqueued locally.
        kafkaTemplate.send(record).get(10, TimeUnit.SECONDS);
    }
}
