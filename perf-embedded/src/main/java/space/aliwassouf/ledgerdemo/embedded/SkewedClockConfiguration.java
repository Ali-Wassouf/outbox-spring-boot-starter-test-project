package space.aliwassouf.ledgerdemo.embedded;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import space.aliwassouf.outbox.core.time.DatabaseOutboxClock;
import space.aliwassouf.outbox.core.time.LocalOutboxClock;
import space.aliwassouf.outbox.core.time.OutboxClock;

import javax.sql.DataSource;
import java.time.Clock;
import java.time.Duration;

/**
 * S19 in perf-embedded (L8): replaces the starter's OutboxClock bean on one instance with one over
 * a java.time.Clock that runs {@code perf.skew-ms} off. With {@code outbox.clock.source=DATABASE}
 * the DatabaseOutboxClock measures that offset against Postgres and cancels it (must PASS); with
 * {@code LOCAL} the skewed clock is used as is (the expected-fail control: C21 must FAIL).
 * Added as a source by EmbeddedRun only for the skewed instance; the only perf-embedded class that
 * needs the L8 API.
 */
@Configuration(proxyBeanMethods = false)
public class SkewedClockConfiguration {

    @Bean
    OutboxClock outboxClock(DataSource dataSource, @Value("${perf.skew-ms}") long skewMs,
            @Value("${outbox.clock.source:DATABASE}") String source,
            @Value("${outbox.clock.refresh-interval:5s}") Duration refresh) {
        Clock skewed = Clock.offset(Clock.systemUTC(), Duration.ofMillis(skewMs));
        return "LOCAL".equalsIgnoreCase(source) ? new LocalOutboxClock(skewed)
                : new DatabaseOutboxClock(dataSource, skewed, refresh);
    }
}
