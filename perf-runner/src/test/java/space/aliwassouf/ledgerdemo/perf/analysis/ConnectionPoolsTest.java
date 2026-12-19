package space.aliwassouf.ledgerdemo.perf.analysis;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class ConnectionPoolsTest {

    private static Map<String, Object> prom(String container, long t, double pending, double active) {
        return Map.of("container", container, "t", t, "outbox_pool_pending", pending, "outbox_pool_active", active,
                "outbox_pool_max", 4.0);
    }

    @Test
    void seriesAndWaitingSharePerReplicaNamedFromTheNodeSamples() {
        List<Map<String, Object>> promSamples = List.of(
                prom("c1", 1_000, 0, 2), prom("c1", 3_000, 2, 4), prom("c1", 5_000, 0, 1), prom("c1", 7_000, 1, 4),
                prom("c2", 1_000, 0, 1), prom("c2", 3_000, 0, 2),
                Map.of("container", "consumer", "t", 1_000L, "hikaricp_connections_pending", 3.0));
        List<Map<String, Object>> nodeSamples = List.of(
                Map.of("container", "c1", "name", "perflab-ledger-service-1"),
                Map.of("container", "c2", "name", "perflab-ledger-service-2"));

        Map<String, Object> pool = MetricsAggregator.pool(promSamples, nodeSamples, 1_000, MetricsAggregator.OUTBOX_POOL);

        @SuppressWarnings("unchecked")
        Map<String, List<double[]>> series = (Map<String, List<double[]>>) pool.get("series");
        assertThat(series).containsOnlyKeys("perflab-ledger-service-1", "perflab-ledger-service-2");
        assertThat(series.get("perflab-ledger-service-1").get(1)).containsExactly(2.0, 2.0, 4.0, 4.0);
        assertThat(pool.get("summary")).isEqualTo(Map.of(
                "perflab-ledger-service-1", Map.of("waitingShare", 0.5, "maxWaiting", 2.0, "maxActive", 4.0, "size", 4.0),
                "perflab-ledger-service-2", Map.of("waitingShare", 0.0, "maxWaiting", 0.0, "maxActive", 2.0, "size", 4.0)));
        assertThat((double) pool.get("worstWaitingShare")).isEqualTo(0.5);
    }

    @Test
    void emptyWhenTheLibraryHasNoPoolOfItsOwn() {
        Map<String, Object> pool = MetricsAggregator.pool(
                List.of(Map.of("container", "c1", "t", 1_000L, "hikaricp_connections_pending", 3.0)), List.of(), 0,
                MetricsAggregator.OUTBOX_POOL);

        assertThat((Map<?, ?>) pool.get("series")).isEmpty();
        assertThat((double) pool.get("worstWaitingShare")).isZero();
    }

    @Test
    void theApplicationPoolComesFromTheSameScrapeWithoutTheConsumer() {
        List<Map<String, Object>> promSamples = List.of(
                Map.of("container", "c1", "t", 1_000L, "hikaricp_connections_pending", 0.0, "hikaricp_connections_active", 5.0,
                        "hikaricp_connections_max", 5.0, "outbox_pool_pending", 0.0),
                Map.of("container", "c1", "t", 3_000L, "hikaricp_connections_pending", 190.0, "hikaricp_connections_active", 5.0,
                        "hikaricp_connections_max", 5.0, "outbox_pool_pending", 0.0),
                Map.of("container", "consumer", "t", 1_000L, "hikaricp_connections_pending", 7.0));

        Map<String, Object> pool = MetricsAggregator.pool(promSamples,
                List.of(Map.of("container", "c1", "name", "perflab-ledger-service-1")), 1_000, MetricsAggregator.APP_POOL);

        assertThat(new java.util.ArrayList<Object>(((Map<?, ?>) pool.get("series")).keySet())).containsExactly("perflab-ledger-service-1");
        assertThat(pool.get("summary")).isEqualTo(Map.of("perflab-ledger-service-1",
                Map.of("waitingShare", 0.5, "maxWaiting", 190.0, "maxActive", 5.0, "size", 5.0)));
    }
}
