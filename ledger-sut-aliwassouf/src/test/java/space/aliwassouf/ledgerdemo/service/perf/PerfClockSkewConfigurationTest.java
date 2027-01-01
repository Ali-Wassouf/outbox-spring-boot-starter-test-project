package space.aliwassouf.ledgerdemo.service.perf;

import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PerfClockSkewConfigurationTest {

    @Test
    void parsesTheSkewFormats() {
        assertThat(PerfClockSkewConfiguration.parse("+20s")).isEqualTo(Duration.ofSeconds(20));
        assertThat(PerfClockSkewConfiguration.parse("-20s")).isEqualTo(Duration.ofSeconds(-20));
        assertThat(PerfClockSkewConfiguration.parse("+5")).isEqualTo(Duration.ofSeconds(5));
        assertThat(PerfClockSkewConfiguration.parse("+2m")).isEqualTo(Duration.ofMinutes(2));
        assertThat(PerfClockSkewConfiguration.parse(" ")).isZero();
        assertThat(PerfClockSkewConfiguration.parse(null)).isZero();
        assertThatThrownBy(() -> PerfClockSkewConfiguration.parse("+3x")).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void wallClockRunsAheadByTheSkew() {
        Clock skewed = new PerfClockSkewConfiguration().perfWallClock("+20s");
        long diff = skewed.millis() - System.currentTimeMillis();
        assertThat(diff).isBetween(19_900L, 20_100L);
    }
}
