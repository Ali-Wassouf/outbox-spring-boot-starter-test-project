package space.aliwassouf.ledgerdemo.perf.adapter;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/**
 * Everything the runner knows about one outbox library: which system-under-test module to build,
 * what the library claims to do, and how to read its tables and metrics. The core invariants (C1,
 * C2, C3, C5, C11) compare the business tables with the consumer's and need only
 * {@link #outboxRowsQuery()}; everything else is optional, and a missing part is a SKIP.
 *
 * <p>Outbox rows are read in one normalised shape whatever the library: {@code id, account_id,
 * business_tx_id, aggregate_version, status, attempts, created_at, updated_at}, where status is one
 * of {@code PENDING}, {@code PROCESSING} (claimed, in flight), {@code PUBLISHED} (delivered, done)
 * and {@code FAILED}, and aggregate_version and attempts are null when the library has none.
 */
public interface OutboxAdapter {

    /** The adapter's id, as --adapter takes it. */
    String name();

    /** The library, in words, for the report. */
    String library();

    /** The ledger-sut-&lt;library&gt; module compose builds as the ledger-service image. */
    String serviceModule();

    /**
     * The Maven profile in the root pom that adds this library's modules to the build (its service module and
     * anything else that depends on the library). The harness modules build without any outbox library.
     */
    default String buildProfile() {
        return "sut-" + name();
    }

    Set<Feature> features();

    /** Whether perf-embedded (mode E: relay instances in one JVM, exact timing) can run this library. */
    default boolean embedded() {
        return false;
    }

    default boolean has(Feature feature) {
        return features().contains(feature);
    }

    /** The scenario knobs' defaults (BATCH_SIZE, POLL_INTERVAL, ...); the module maps them to the library's settings. */
    Map<String, String> defaultEnv();

    /** Whether this run's settings ask the library for per-aggregate order. */
    default boolean ordered(Map<String, String> env) {
        return has(Feature.PER_AGGREGATE_ORDER);
    }

    /** The normalised outbox rows (see the class comment). */
    String outboxRowsQuery();

    /** {@code status, n}: normalised status counts, sampled every second. */
    String statusCountsQuery();

    /** {@code age}: seconds since the oldest PENDING row was created, 0 when there is none. */
    String oldestPendingQuery();

    /** C7: rows still unfinished this many seconds after they were created; empty without a retry ceiling. */
    default Optional<String> retryOverdueQuery(long boundSec) {
        return Optional.empty();
    }

    /**
     * More per-second database samples: each query returns one row, and each column becomes a
     * sample key under its label (relayInstances, liveInstances, overduePrune feed C10).
     */
    default List<String> extraSampleQueries() {
        return List.of();
    }

    /**
     * C22: aggregates whose unfinished events don't have exactly one head on their lowest version,
     * as {aggregate_id, unfinished, marked, lowest version, lowest marked version (-1)}; empty when
     * this build of the library has no head marker.
     */
    default Optional<List<Object[]>> brokenHeads(Connection c) throws SQLException {
        return Optional.empty();
    }

    Optional<AuditSpec> audit();

    /** The comment that starts the library's claim statement in pg_stat_statements, without the delimiters. */
    default Optional<String> claimStatementMarker() {
        return Optional.empty();
    }

    /** Plans for the report's appendix when the claim statement is not found: key (claimPlan, cleanupPlan) to EXPLAIN. */
    default Map<String, String> appendixPlans() {
        return Map.of();
    }

    MetricNames metrics();

    /** The instance currently holding the most PROCESSING rows (S8's "kill the busiest"); empty without owners. */
    default Optional<String> busiestOwnerQuery() {
        return Optional.empty();
    }

    /** A preload group: {@code rows} events spread evenly over {@code accounts}. */
    record PreloadGroup(List<UUID> accounts, long rows) {
    }

    /**
     * PRELOAD: writes PENDING events straight into the library's tables, with the matching account,
     * account_transaction rows (account_seq 1..n) and the library's own counters, as if published.
     */
    default void preloadOutbox(Connection c, List<PreloadGroup> groups, int partitionCount, long openingBalance)
            throws SQLException {
        throw new UnsupportedOperationException(name() + " cannot preload a backlog");
    }

    /**
     * CLEANUP (S10, S14): backdates {@code count} finished rows by 400 days and returns them as
     * {@code id, business_tx_id, status}, so C10 can check they are cleaned up and C1 can excuse them.
     */
    default List<Map<String, Object>> ageRows(Connection c, int count) throws SQLException {
        throw new UnsupportedOperationException(name() + " has no cleanup to test");
    }
}
