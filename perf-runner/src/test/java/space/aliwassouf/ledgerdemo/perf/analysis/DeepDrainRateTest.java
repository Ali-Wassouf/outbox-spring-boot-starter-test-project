package space.aliwassouf.ledgerdemo.perf.analysis;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class DeepDrainRateTest {

    private static Map<String, Object> sample(long t, long pending) {
        return Map.of("t", t, "status", Map.of("PENDING", pending, "PROCESSING", 0L));
    }

    @Test
    void measuresTheSlopeBetweenNinetyAndTenPercentOfTheDeepRows() {
        // 30k open: 10k singles drain fast (200/s), then 20k deep rows at 70/s.
        List<Map<String, Object>> samples = new ArrayList<>();
        long open = 30_000;
        for (long t = 0; open > 0; t += 1000) {
            samples.add(sample(t, open));
            open -= open > 20_000 ? 200 : 70;
        }
        samples.add(sample(999_000, 0));

        assertThat(MetricsAggregator.deepDrainRate(samples, 20_000, 0)).isCloseTo(70, org.assertj.core.data.Offset.offset(1.0));
    }

    @Test
    void isNaNWhenTheBacklogNeverDrainedThatFar() {
        List<Map<String, Object>> samples = List.of(sample(0, 20_000), sample(1000, 15_000));
        assertThat(MetricsAggregator.deepDrainRate(samples, 20_000, 0)).isNaN();
    }
}
