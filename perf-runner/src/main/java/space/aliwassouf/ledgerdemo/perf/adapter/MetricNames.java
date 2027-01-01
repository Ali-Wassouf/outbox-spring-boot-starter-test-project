package space.aliwassouf.ledgerdemo.perf.adapter;

/**
 * A library's Micrometer names in the Prometheus exposition. The samplers store each under the
 * harness's canonical name (the names of outbox-spring-boot-starter, which the metrics and the
 * report read), so every library's numbers land in the same place. Null: the library has no such
 * metric, and the panels that need it stay empty.
 *
 * @param pool the Hikari pool name of the library's own connection pool, kept apart as
 *             {@code outbox_pool_*}; null when the library uses the application's pool
 */
public record MetricNames(String published, String dispatchFailures, String dispatchLatencySum,
        String dispatchLatencyCount, String pending, String pool) {

    public static final String PUBLISHED = "outbox_events_published_total";
    public static final String DISPATCH_FAILURES = "outbox_events_dispatch_failures_total";
    public static final String DISPATCH_LATENCY_SUM = "outbox_dispatch_latency_seconds_sum";
    public static final String DISPATCH_LATENCY_COUNT = "outbox_dispatch_latency_seconds_count";
    public static final String PENDING = "outbox_events_pending";

    /** The library's name for a canonical one, or null. */
    public String libraryName(String canonical) {
        return switch (canonical) {
            case PUBLISHED -> published;
            case DISPATCH_FAILURES -> dispatchFailures;
            case DISPATCH_LATENCY_SUM -> dispatchLatencySum;
            case DISPATCH_LATENCY_COUNT -> dispatchLatencyCount;
            case PENDING -> pending;
            default -> canonical;
        };
    }
}
