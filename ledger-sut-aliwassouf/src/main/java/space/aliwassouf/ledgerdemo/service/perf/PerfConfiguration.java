package space.aliwassouf.ledgerdemo.service.perf;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/** Perf-lab endpoints and the chaos layer; only with {@code perf.enabled=true}. */
@Configuration
@ConditionalOnProperty(prefix = "perf", name = "enabled", havingValue = "true")
public class PerfConfiguration {

    @Bean
    public ChaosControl chaosControl() {
        return new ChaosControl();
    }
}
