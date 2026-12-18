package space.aliwassouf.ledgerdemo.perf.analysis;

import org.junit.jupiter.api.Test;
import space.aliwassouf.ledgerdemo.perf.util.Json;

import java.io.InputStream;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * S23's expectations against the numbers of run 20261213-200152 (smoke, 4 replicas): the scan claim
 * should WARN on its query time, the head-marker claim should pass, and both drain at the ordering
 * cap. The deep drain rates (70 and 71 events/s) were read off the backlog series of that run.
 */
class S23ExpectationsTest {

    @SuppressWarnings("unchecked")
    private static Map<String, String> verdicts(Map<String, Object> values) throws Exception {
        try (InputStream in = S23ExpectationsTest.class.getResourceAsStream("/expectations.yaml")) {
            Map<String, Object> spec = (Map<String, Object>) Json.yaml(in, Map.class).get("S23");
            List<Map<String, Object>> scored = ExpectationEvaluator.evaluate(spec, values, null, false);
            return scored.stream().collect(Collectors.toMap(r -> (String) r.get("name"),
                    r -> (String) r.get("verdict"), (a, b) -> a, LinkedHashMap::new));
        }
    }

    private static Map<String, Object> run(double handler, double completion, double claimP50, double deepRate,
                                           double dbMean, double dbMax, double dbDeepMean) {
        Map<String, Object> v = new LinkedHashMap<>();
        v.put("batch", 50);
        v.put("poll_interval", 1.0);
        v.put("replicas", 4);
        v.put("max_claims", 10);
        v.put("deep_accounts", 10);
        v.put("handler_latency_mean", handler);
        v.put("completion_writes", completion);
        v.put("claim_p50", claimP50);
        v.put("deep_drain_rate", deepRate);
        v.put("drain_rate_per_replica", 20.5);
        v.put("claim_db_mean_ms", dbMean);
        v.put("claim_db_max_ms", dbMax);
        v.put("claim_db_deep_mean_ms", dbDeepMean);
        v.put("claim_p99_ms", 90.0);
        v.put("claim_p99_ms_deep", 800.0);
        return v;
    }

    @Test
    void scanWarnsOnItsQueryTimeAndHeadMarkerPasses() throws Exception {
        Map<String, String> scan = verdicts(run(0.00433, 0.007993, 0.014687, 71, 8.827, 73.929, 36.245));
        Map<String, String> headMarker = verdicts(run(0.00337, 0.008421, 0.004755, 70, 0.192, 4.851, 1.78));

        assertThat(scan).containsEntry("deep_drain_rate", "PASS").containsEntry("claim_db_deep_mean_ms", "WARN")
                .containsEntry("claim_db_max_ms", "WARN");
        assertThat(headMarker).containsEntry("deep_drain_rate", "PASS").containsEntry("claim_db_deep_mean_ms", "PASS")
                .containsEntry("claim_db_max_ms", "PASS");
        for (String reportOnly : List.of("drain_rate_per_replica", "claim_db_mean_ms", "claim_p99_ms", "claim_p99_ms_deep")) {
            assertThat(headMarker.get(reportOnly)).as(reportOnly).isEqualTo("INFO");
        }
    }
}
