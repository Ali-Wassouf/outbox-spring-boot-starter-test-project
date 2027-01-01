package space.aliwassouf.ledgerdemo.perf.sample;

import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class PromLineTest {

    @Test
    void keepsTheOutboxPoolApartFromTheApplicationPool() {
        Map<String, Object> sample = new LinkedHashMap<>();
        Samplers.addPromLine(sample, "hikaricp_connections_pending{pool=\"HikariPool-1\"} 12.0");
        Samplers.addPromLine(sample, "hikaricp_connections_pending{pool=\"outbox\"} 1.0");
        Samplers.addPromLine(sample, "hikaricp_connections_active{application=\"ledger-service\",pool=\"outbox\"} 3.0");
        Samplers.addPromLine(sample, "hikaricp_connections_max{pool=\"outbox\"} 4.0");
        Samplers.addPromLine(sample, "hikaricp_connections_max{pool=\"HikariPool-1\"} 5.0");

        assertThat(sample).containsEntry("hikaricp_connections_pending", 12.0)
                .containsEntry("hikaricp_connections_max", 5.0)
                .containsEntry("outbox_pool_pending", 1.0)
                .containsEntry("outbox_pool_active", 3.0)
                .containsEntry("outbox_pool_max", 4.0);
    }

    @Test
    void stillSumsSeriesThatDifferOnlyInOtherLabels() {
        Map<String, Object> sample = new LinkedHashMap<>();
        Samplers.addPromLine(sample, "# HELP outbox_events_pending pending");
        Samplers.addPromLine(sample, "outbox_events_published_total{type=\"a\"} 2.0");
        Samplers.addPromLine(sample, "outbox_events_published_total{type=\"b\"} 3.0");
        Samplers.addPromLine(sample, "some_other_metric 9.0");

        assertThat(sample).containsOnlyKeys("outbox_events_published_total")
                .containsEntry("outbox_events_published_total", 5.0);
    }
}
