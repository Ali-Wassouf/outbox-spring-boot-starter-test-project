package space.aliwassouf.ledgerdemo.perf.sample;

import org.junit.jupiter.api.Test;
import space.aliwassouf.ledgerdemo.perf.adapter.TestAdapters;

import java.util.LinkedHashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class MetricNamesTest {

    @Test
    void aLibrarysOwnMetricNamesAreStoredUnderTheCanonicalOnes() {
        Map<String, String> canonical = Samplers.canonicalNames(TestAdapters.claiming().metrics());
        Map<String, Object> sample = new LinkedHashMap<>();
        Samplers.addPromLine(sample, "lib_sent_total{topic=\"a\"} 4.0", canonical, null);
        Samplers.addPromLine(sample, "hikaricp_connections_pending{pool=\"outbox\"} 1.0", canonical, null);
        assertThat(sample).containsEntry("outbox_events_published_total", 4.0)
                .as("no library pool: every Hikari pool is the application's").containsEntry("hikaricp_connections_pending", 1.0)
                .doesNotContainKey("outbox_pool_pending");
    }
}
