package space.aliwassouf.ledgerdemo.service.outbox;

import org.springframework.beans.factory.InitializingBean;
import org.springframework.boot.convert.DurationStyle;
import org.springframework.core.env.Environment;

import java.time.Duration;

/**
 * Refuses to start unless {@code delivery.timeout.ms < ledger.kafka.send-timeout <
 * outbox.relay.handler-timeout} (finding T5). Otherwise a send the handler (or the relay) gave up
 * on can still be delivered later by the producer's own retries, after another replica already
 * sent a newer version: a stale delivery caused by the app, not the library.
 */
public class ProducerSettingsCheck implements InitializingBean {

    private final Environment environment;

    public ProducerSettingsCheck(Environment environment) {
        this.environment = environment;
    }

    @Override
    public void afterPropertiesSet() {
        long deliveryTimeoutMs = Long.parseLong(environment.getProperty(
                "spring.kafka.producer.properties.delivery.timeout.ms", "120000"));
        Duration sendTimeout = duration("ledger.kafka.send-timeout", "5s");
        Duration handlerTimeout = duration("outbox.relay.handler-timeout", "1m");
        if (deliveryTimeoutMs >= sendTimeout.toMillis()) {
            throw new IllegalStateException("delivery.timeout.ms (" + deliveryTimeoutMs
                    + ") must be shorter than ledger.kafka.send-timeout (" + sendTimeout + ")");
        }
        long maxBlockMs = Long.parseLong(environment.getProperty(
                "spring.kafka.producer.properties.max.block.ms", "60000"));
        if (maxBlockMs + sendTimeout.toMillis() >= handlerTimeout.toMillis()) {
            throw new IllegalStateException("max.block.ms (" + maxBlockMs + ") + ledger.kafka.send-timeout ("
                    + sendTimeout + ") must be shorter than outbox.relay.handler-timeout (" + handlerTimeout
                    + "): send() blocks for metadata before the send wait starts");
        }
    }

    private Duration duration(String key, String fallback) {
        return DurationStyle.detectAndParse(environment.getProperty(key, fallback));
    }
}
