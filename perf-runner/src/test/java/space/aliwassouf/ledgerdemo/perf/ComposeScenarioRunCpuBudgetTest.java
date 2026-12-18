package space.aliwassouf.ledgerdemo.perf;

import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class ComposeScenarioRunCpuBudgetTest {

    @Test
    void s19sStackIsOverCommittedOnAFiveCpuDockerVm() {
        Map<String, Map<String, Object>> limits = Map.of(
                "ledger-service-1", Map.of("cpus", 0.5), "ledger-service-2", Map.of("cpus", 0.5),
                "ledger-service-3", Map.of("cpus", 0.5), "ledger-service-skewed-1", Map.of("cpus", 0.5),
                "postgres", Map.of("cpus", 1.5), "kafka", Map.of("cpus", 1.0), "ledger-consumer", Map.of("cpus", 1.0),
                "nginx", Map.of("cpus", 0.25), "toxiproxy", Map.of("cpus", 0.35));

        Map<String, Object> budget = ComposeScenarioRun.cpuBudget(limits, 5);

        assertThat(budget.get("limitsCpus")).isEqualTo(6.1);
        assertThat(budget.get("overcommitted")).isEqualTo(true);
        assertThat(ComposeScenarioRun.cpuBudget(limits, 8).get("overcommitted")).isEqualTo(false);
    }
}
