package space.aliwassouf.ledgerdemo.service.perf;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import space.aliwassouf.outbox.autoconfigure.OutboxProperties;
import space.aliwassouf.outbox.core.time.DatabaseOutboxClock;
import space.aliwassouf.outbox.core.time.LocalOutboxClock;
import space.aliwassouf.outbox.core.time.OutboxClock;

import javax.sql.DataSource;
import java.time.Clock;
import java.time.Duration;

/**
 * H3 (S19): a replica whose wall clock runs {@code perf.clock-skew} ahead of (or behind) the
 * database and the other replicas, as the outbox library sees it.
 *
 * <p>The skew is applied to the base clock of the {@link OutboxClock} bean, which replaces the
 * starter's default ({@code @ConditionalOnMissingBean}) and keeps its settings:
 * {@code outbox.clock.source} DATABASE measures its offset to Postgres on the skewed clock (so the
 * skew must cancel out), LOCAL uses the skewed clock as is (the control). Every time comparison the
 * library makes goes through that bean: the only direct {@code Instant.now()} calls left in it are
 * the caller's {@code occurredAt} default and entity setters production code doesn't use.
 *
 * <p>This replaced libfaketime, which skewed the whole JVM but made a replica limited to half a CPU
 * start 7x slower (97s against 13s to initialise Spring) and miss perf-runner's readiness timeout.
 */
@Configuration(proxyBeanMethods = false)
public class PerfClockSkewConfiguration {

    /** This replica's wall clock: the system clock shifted by {@code perf.clock-skew} (none by default). */
    @Bean
    public Clock perfWallClock(@Value("${perf.clock-skew:}") String skew) {
        return Clock.offset(Clock.systemUTC(), parse(skew));
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnExpression("'${perf.clock-skew:}'.trim() != ''")
    static class Skewed {

        @Bean
        OutboxClock outboxClock(Clock perfWallClock, DataSource dataSource, OutboxProperties properties) {
            OutboxProperties.Clock clock = properties.getClock();
            if (clock.getSource() == OutboxProperties.ClockSource.LOCAL) {
                return new LocalOutboxClock(perfWallClock);
            }
            DatabaseOutboxClock databaseClock = new DatabaseOutboxClock(dataSource, perfWallClock, clock.getRefreshInterval());
            databaseClock.now();
            return databaseClock;
        }
    }

    /** "+20s", "-20s", "+20" (seconds), "+2m", "+1h"; blank is no skew. */
    static Duration parse(String skew) {
        if (skew == null || skew.isBlank()) {
            return Duration.ZERO;
        }
        String s = skew.trim();
        boolean negative = s.startsWith("-");
        s = s.replaceFirst("^[+-]", "");
        char unit = Character.isDigit(s.charAt(s.length() - 1)) ? 's' : s.charAt(s.length() - 1);
        double amount = Double.parseDouble(Character.isDigit(s.charAt(s.length() - 1)) ? s : s.substring(0, s.length() - 1));
        long millis = Math.round(amount * switch (unit) {
            case 's' -> 1_000;
            case 'm' -> 60_000;
            case 'h' -> 3_600_000;
            default -> throw new IllegalArgumentException("perf.clock-skew: unknown unit in '" + skew + "'");
        });
        return Duration.ofMillis(negative ? -millis : millis);
    }
}
