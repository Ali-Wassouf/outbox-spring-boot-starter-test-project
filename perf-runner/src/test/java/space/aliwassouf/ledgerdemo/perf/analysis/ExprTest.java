package space.aliwassouf.ledgerdemo.perf.analysis;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class ExprTest {

    @Test
    void evaluatesTheThroughputModel() {
        double rate = Expr.eval("batch / (batch * handler_latency_mean + poll_interval + claim_p50)",
                Map.of("batch", 50, "handler_latency_mean", 0.003, "poll_interval", 1, "claim_p50", 0));
        assertThat(rate).isCloseTo(43.48, org.assertj.core.data.Offset.offset(0.01));
        assertThat(Expr.eval("max(1, 2) * -3 + min(4, 5)", Map.<String, Number>of())).isEqualTo(-2);
    }

    @Test
    void scoresModelAndAbsoluteExpectations() {
        Map<String, Object> spec = Map.of(
                "throughput_per_replica", Map.of("kind", "model", "formula", "batch / cycle",
                        "tolerance", Map.of("warn", 0.8, "fail", 0.6)),
                "wasted_attempts", Map.of("kind", "absolute", "target", "== 0"));
        List<Map<String, Object>> r = ExpectationEvaluator.evaluate(spec,
                Map.of("batch", 50, "cycle", 1.25, "throughput_per_replica", 30.0, "wasted_attempts", 0L), null, false);
        assertThat(r).extracting(m -> m.get("verdict")).containsExactlyInAnyOrder("WARN", "PASS");
    }
}
