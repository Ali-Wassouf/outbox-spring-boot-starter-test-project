package space.aliwassouf.ledgerdemo.consumer;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

/**
 * The default error handler retries a failing batch nine times and then skips it, which makes a
 * consumer bug look like events lost by the outbox. This verification consumer never skips: a
 * batch that can't be stored is retried every second, so the problem shows as consumer lag and a
 * drain timeout, with the exception in the log.
 */
@Configuration
public class ConsumerErrorHandling {

    @Bean
    public DefaultErrorHandler kafkaErrorHandler() {
        return new DefaultErrorHandler(new FixedBackOff(1000L, FixedBackOff.UNLIMITED_ATTEMPTS));
    }
}
