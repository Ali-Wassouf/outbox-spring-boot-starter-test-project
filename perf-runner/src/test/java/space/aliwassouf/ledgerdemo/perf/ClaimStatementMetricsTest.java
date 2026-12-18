package space.aliwassouf.ledgerdemo.perf;

import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class ClaimStatementMetricsTest {

    @Test
    void copiesThePostgresStatementTimesOfBothCaptures() {
        Map<String, Object> appendix = Map.of(
                "claimQuery", Map.of("statement", Map.of("mean_ms", 0.192, "max_ms", 4.851)),
                "claimQueryDeep", Map.of("statement", Map.of("mean_ms", "1.78")));
        Map<String, Object> metrics = new LinkedHashMap<>();

        ComposeScenarioRun.claimStatementMetrics(appendix, metrics);

        assertThat(metrics).containsEntry("claim_db_mean_ms", 0.192).containsEntry("claim_db_max_ms", 4.851)
                .containsEntry("claim_db_deep_mean_ms", 1.78);
    }

    @Test
    void leavesThemOutWithoutPgStatStatements() {
        Map<String, Object> metrics = new LinkedHashMap<>();
        ComposeScenarioRun.claimStatementMetrics(Map.of("claimQuery", Map.of()), metrics);
        assertThat(metrics).isEmpty();
    }
}
