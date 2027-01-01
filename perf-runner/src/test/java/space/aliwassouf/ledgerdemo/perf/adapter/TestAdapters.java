package space.aliwassouf.ledgerdemo.perf.adapter;

import java.util.EnumSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/** Adapters for tests: a library that claims only the given features (a CDC outbox claims none). */
public final class TestAdapters {

    private TestAdapters() {
    }

    public static OutboxAdapter claiming(Feature... features) {
        Set<Feature> set = features.length == 0 ? EnumSet.noneOf(Feature.class) : EnumSet.of(features[0], features);
        return new OutboxAdapter() {
            @Override
            public String name() {
                return "test-library";
            }

            @Override
            public String library() {
                return "a library for tests";
            }

            @Override
            public String serviceModule() {
                return "ledger-sut-test";
            }

            @Override
            public Set<Feature> features() {
                return set;
            }

            @Override
            public Map<String, String> defaultEnv() {
                return Map.of();
            }

            @Override
            public String outboxRowsQuery() {
                return "select 1";
            }

            @Override
            public String statusCountsQuery() {
                return "select 1";
            }

            @Override
            public String oldestPendingQuery() {
                return "select 1";
            }

            @Override
            public Optional<AuditSpec> audit() {
                return Optional.empty();
            }

            @Override
            public MetricNames metrics() {
                return new MetricNames("lib_sent_total", null, null, null, null, null);
            }
        };
    }
}
