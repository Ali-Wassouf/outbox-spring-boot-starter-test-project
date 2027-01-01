package space.aliwassouf.ledgerdemo.service.outbox;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.annotation.Primary;
import space.aliwassouf.ledgerdemo.service.perf.ChaosControl;
import space.aliwassouf.ledgerdemo.service.perf.ChaosTransport;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;

import java.time.Duration;

@Configuration
public class TransportConfiguration {

    /** The real transport; perf mode declares its own Transport that wraps this one. */
    @Bean
    public KafkaTransport kafkaTransport(KafkaTemplate<String, String> kafkaTemplate,
            @Value("${ledger.kafka.send-timeout:5s}") Duration sendTimeout) {
        // Fetch the topic's metadata now, before the relay starts: otherwise the first batch's first
        // send blocks on it and can run into the handler timeout (seen as a 13s stall at startup).
        for (int attempt = 1; attempt <= 30; attempt++) {
            try {
                if (!kafkaTemplate.partitionsFor(KafkaAccountEventHandler.TOPIC).isEmpty()) {
                    break;
                }
            } catch (RuntimeException e) {
                org.slf4j.LoggerFactory.getLogger(TransportConfiguration.class)
                        .info("waiting for Kafka metadata of {} (attempt {}): {}", KafkaAccountEventHandler.TOPIC,
                                attempt, e.toString());
            }
        }
        return new KafkaTransport(kafkaTemplate, sendTimeout);
    }

    /** In perf mode ({@code perf.enabled=true}) the Kafka transport is wrapped by the chaos layer. */
    @Bean
    @Primary
    public Transport transport(KafkaTransport kafkaTransport, ObjectProvider<ChaosControl> chaos) {
        ChaosControl control = chaos.getIfAvailable();
        return control == null ? kafkaTransport : new ChaosTransport(kafkaTransport, control);
    }

    @Bean
    public ProducerSettingsCheck producerSettingsCheck(org.springframework.core.env.Environment environment) {
        return new ProducerSettingsCheck(environment);
    }
}
