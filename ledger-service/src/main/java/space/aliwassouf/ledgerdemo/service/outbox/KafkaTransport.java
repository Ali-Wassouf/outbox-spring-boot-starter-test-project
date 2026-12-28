package space.aliwassouf.ledgerdemo.service.outbox;

import space.aliwassouf.outbox.core.handler.DownstreamUnavailableException;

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
 *
 * <p>A send that failed because Kafka can't be reached (a timeout, or a retriable error such as a
 * lost connection) is thrown as {@link DownstreamUnavailableException}: the relay's circuit breaker
 * then pauses deliveries at the first failure, without counting it as an attempt. Other failures
 * (a record too large, a serialization error) are the event's own and count as usual. S26, 19 Dec:
 * without this, a replica only paused after 10 different events had failed, which took 13 to 19
 * counted failures and about 20 s, because the same events kept coming back on a 1 s backoff.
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
        try {
            kafkaTemplate.send(record).get(sendTimeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            throw e;
        } catch (Exception e) {
            if (kafkaUnreachable(e)) {
                throw new DownstreamUnavailableException("Kafka unreachable: " + e.getMessage(), e);
            }
            throw e;
        }
    }

    /**
     * Whether the send failed because Kafka can't be reached rather than because of this record:
     * our own wait timed out, or the producer gave up with a retriable error (its
     * {@code TimeoutException} when metadata or the ack doesn't come, a network error, a leader change).
     */
    static boolean kafkaUnreachable(Throwable e) {
        for (Throwable t = e; t != null; t = t.getCause() == t ? null : t.getCause()) {
            if (t instanceof java.util.concurrent.TimeoutException
                    || t instanceof org.apache.kafka.common.errors.RetriableException) {
                return true;
            }
        }
        return false;
    }
}
