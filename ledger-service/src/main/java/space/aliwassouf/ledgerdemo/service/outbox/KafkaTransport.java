package space.aliwassouf.ledgerdemo.service.outbox;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.kafka.core.KafkaTemplate;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Blocks for the broker ack, at most {@code sendTimeout}. The producer's own
 * {@code delivery.timeout.ms} is shorter than that wait ({@link ProducerSettingsCheck}), so a send
 * this transport gave up on has also been given up by the producer: no late copy can arrive after
 * a newer version (finding T5).
 */
public class KafkaTransport implements Transport {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final Duration sendTimeout;

    public KafkaTransport(KafkaTemplate<String, String> kafkaTemplate, Duration sendTimeout) {
        this.kafkaTemplate = kafkaTemplate;
        this.sendTimeout = sendTimeout;
    }

    @Override
    public void send(OutboundMessage message) throws Exception {
        ProducerRecord<String, String> record = new ProducerRecord<>(message.topic(), message.key(), message.value());
        for (Map.Entry<String, String> header : message.headers().entrySet()) {
            record.headers().add(header.getKey(), header.getValue().getBytes(StandardCharsets.UTF_8));
        }
        kafkaTemplate.send(record).get(sendTimeout.toMillis(), TimeUnit.MILLISECONDS);
    }
}
