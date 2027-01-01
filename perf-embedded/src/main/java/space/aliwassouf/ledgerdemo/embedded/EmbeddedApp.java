package space.aliwassouf.ledgerdemo.embedded;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.context.annotation.Bean;

/** One relay instance: the starter's own auto-configuration plus the in-memory handler. */
@SpringBootConfiguration
@EnableAutoConfiguration
public class EmbeddedApp {

    @Bean
    EmbeddedHandler embeddedHandler(@Value("${perf.node}") String node,
            @Value("${outbox.relay.handler-timeout}") java.time.Duration handlerTimeout) {
        return new EmbeddedHandler(node, handlerTimeout);
    }
}
