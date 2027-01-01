package space.aliwassouf.ledgerdemo.perf.analysis;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class BottleneckRankTest {

    private static Map<String, Object> stage(String name, double util) {
        return Map.of("stage", name, "util", util);
    }

    private static List<Object> ranked(Map<String, Object>... stages) {
        List<Map<String, Object>> list = new ArrayList<>(List.of(stages));
        MetricsAggregator.rankStages(list);
        return list.stream().map(st -> st.get("stage")).toList();
    }

    @Test
    void aSaturatedProxyLimitsTheRunEvenWhenTheRelayBeatsItsModel() {
        // Run 20261228-210653: the relay at 1.17 of its model, toxiproxy at its CPU limit.
        assertThat(ranked(stage("relay poll cycle", 1.169), stage("ledger-service CPU", 0.838), stage("toxiproxy", 1.04)))
                .containsExactly("toxiproxy", "relay poll cycle", "ledger-service CPU");
    }

    @Test
    void anUnsaturatedProxyTakesItsPlaceByUtil() {
        assertThat(ranked(stage("relay poll cycle", 0.95), stage("toxiproxy", 0.6), stage("postgres", 0.7)))
                .containsExactly("relay poll cycle", "postgres", "toxiproxy");
    }

    @Test
    void theLoadGeneratorIsAHarnessStageToo() {
        assertThat(ranked(stage("relay poll cycle", 1.2), stage("load generator", 1.0)))
                .containsExactly("load generator", "relay poll cycle");
    }
}
