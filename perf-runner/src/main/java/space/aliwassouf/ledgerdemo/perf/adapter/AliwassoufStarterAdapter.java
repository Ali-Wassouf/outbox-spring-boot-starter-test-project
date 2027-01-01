package space.aliwassouf.ledgerdemo.perf.adapter;

import space.aliwassouf.ledgerdemo.perf.sample.Db;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/**
 * outbox-spring-boot-starter (space.aliwassouf): a polling relay over {@code outbox_event}, with
 * partitions and heartbeats in {@code relay_instance}, gapless per-aggregate versions from
 * {@code outbox_aggregate_sequence}, claims with an owner, a reaper, head markers, cleanup, and
 * OutboxAdministration's requeue. The system under test is {@code ledger-sut-aliwassouf}.
 */
public final class AliwassoufStarterAdapter implements OutboxAdapter {

    public static final String NAME = "aliwassouf-starter";

    /** Library defaults the scenario env overrides (they mirror docker-compose.yml). */
    static final Map<String, String> DEFAULT_ENV = Map.ofEntries(
            Map.entry("BATCH_SIZE", "50"), Map.entry("POLL_INTERVAL", "1s"), Map.entry("ORDERING", "PER_AGGREGATE"),
            Map.entry("MAX_CLAIMS_PER_AGGREGATE", "10"), Map.entry("PROCESSING_VISIBILITY_TIMEOUT", "5m"),
            Map.entry("HANDLER_TIMEOUT", "8s"), Map.entry("REAPER_INTERVAL", "1m"), Map.entry("RETRY_MAX_INTERVAL", "5m"),
            Map.entry("PERF_TRACE_SAMPLE_PERCENT", "1"), Map.entry("CLAIM_STRATEGY", "head-marker"),
            Map.entry("CIRCUIT_BREAKER", "true"), Map.entry("MAX_BATCHES_PER_POLL", "10"));

    @Override
    public String name() {
        return NAME;
    }

    @Override
    public String library() {
        return "outbox-spring-boot-starter (space.aliwassouf), polling relay";
    }

    @Override
    public String serviceModule() {
        return "ledger-sut-aliwassouf";
    }

    @Override
    public Set<Feature> features() {
        return EnumSet.allOf(Feature.class);
    }

    @Override
    public boolean embedded() {
        return true;
    }

    @Override
    public Map<String, String> defaultEnv() {
        return DEFAULT_ENV;
    }

    @Override
    public boolean ordered(Map<String, String> env) {
        return !"NONE".equals(env.get("ORDERING"));
    }

    @Override
    public String outboxRowsQuery() {
        return "select id, aggregate_id as account_id, (headers::jsonb ->> 'business_tx_id')::uuid as business_tx_id, "
                + "aggregate_version, status, attempts, created_at, updated_at from outbox_event";
    }

    @Override
    public String statusCountsQuery() {
        return "select status, count(*) as n from outbox_event group by status";
    }

    @Override
    public String oldestPendingQuery() {
        return "select coalesce(extract(epoch from (localtimestamp - min(created_at))), 0) as age "
                + "from outbox_event where status = 'PENDING'";
    }

    @Override
    public Optional<String> retryOverdueQuery(long boundSec) {
        return Optional.of("select count(*) from outbox_event where status in ('PENDING','PROCESSING') "
                + "and created_at < localtimestamp - interval '" + boundSec + " seconds'");
    }

    @Override
    public List<String> extraSampleQueries() {
        return List.of("select count(*) as \"relayInstances\", "
                        + "count(*) filter (where last_heartbeat_at > localtimestamp - interval '15 seconds') as \"liveInstances\", "
                        + "count(*) filter (where last_heartbeat_at < localtimestamp - interval '170 seconds') as \"overduePrune\" "
                        + "from relay_instance",
                "select count(*) as \"sequenceRows\" from outbox_aggregate_sequence");
    }

    @Override
    public Optional<List<Object[]>> brokenHeads(Connection c) throws SQLException {
        try (Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("select exists (select 1 from information_schema.columns "
                     + "where table_name = 'outbox_event' and column_name = 'is_head')")) {
            if (!rs.next() || !rs.getBoolean(1)) {
                return Optional.empty(); // a build from before the head marker (L9)
            }
        }
        List<Object[]> broken = new ArrayList<>();
        try (Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("select aggregate_id, count(*), count(*) filter (where is_head), "
                     + "min(aggregate_version), coalesce(min(aggregate_version) filter (where is_head), -1) "
                     + "from outbox_event where status in ('PENDING', 'PROCESSING') group by aggregate_type, aggregate_id "
                     + "having count(*) filter (where is_head) <> 1 "
                     + "or min(aggregate_version) <> coalesce(min(aggregate_version) filter (where is_head), -1)")) {
            while (rs.next()) {
                broken.add(new Object[]{rs.getString(1), rs.getLong(2), rs.getLong(3), rs.getLong(4), rs.getLong(5)});
            }
        }
        return Optional.of(broken);
    }

    @Override
    public Optional<AuditSpec> audit() {
        return Optional.of(new AuditSpec("outbox_event_audit", "select audit_id, event_id, op, old_status, new_status, "
                + "coalesce(attempts, 0), locked_by, "
                + "coalesce((extract(epoch from processing_started_at) * 1000000)::bigint, 0), "
                + "coalesce((extract(epoch from next_retry_at) * 1000000)::bigint, 0), aggregate_id, "
                + "coalesce(aggregate_version, 0), (extract(epoch from db_time) * 1000000)::bigint, txid "
                + "from outbox_event_audit order by audit_id"));
    }

    @Override
    public Optional<String> claimStatementMarker() {
        return Optional.of("outbox_claim");
    }

    @Override
    public Map<String, String> appendixPlans() {
        return Map.of(
                "claimPlan", "explain (analyze, buffers) select e.* from outbox_event e "
                        + "where e.status = 'PENDING' and (e.next_retry_at is null or e.next_retry_at <= localtimestamp) "
                        + "and e.partition_key between 0 and 63 and not exists (select 1 from outbox_event o "
                        + "where o.aggregate_type = e.aggregate_type and o.aggregate_id = e.aggregate_id "
                        + "and o.aggregate_version < e.aggregate_version and o.status in ('PENDING', 'PROCESSING')) "
                        + "order by e.created_at, e.id limit 50 for update",
                "cleanupPlan", "explain (analyze, buffers) select e.id from outbox_event e "
                        + "where e.status = 'PUBLISHED' and e.updated_at < localtimestamp - interval '30 days' limit 500");
    }

    @Override
    public MetricNames metrics() {
        return new MetricNames(MetricNames.PUBLISHED, MetricNames.DISPATCH_FAILURES, MetricNames.DISPATCH_LATENCY_SUM,
                MetricNames.DISPATCH_LATENCY_COUNT, MetricNames.PENDING, "outbox");
    }

    @Override
    public Optional<String> busiestOwnerQuery() {
        return Optional.of("select locked_by as owner, count(*) as n from outbox_event where status = 'PROCESSING' "
                + "group by locked_by order by n desc");
    }

    /**
     * Versions of one account are created 1ms apart from an hour ago, so a deep account's later
     * versions sort among the other accounts' heads (claim order is created_at, id). account_seq
     * equals aggregate_version: both start at 1 on accounts with no other event.
     */
    @Override
    public void preloadOutbox(Connection c, List<PreloadGroup> groups, int partitionCount, long openingBalance)
            throws SQLException {
        c.setAutoCommit(false);
        Db.exec(c, "create temp table perf_accounts (id uuid primary key, pkey int, n int) on commit drop");
        try (PreparedStatement ps = c.prepareStatement("insert into perf_accounts values (?, ?, ?)")) {
            int batched = 0;
            for (PreloadGroup g : groups) {
                int perAccount = (int) Math.max(1, g.rows() / g.accounts().size());
                for (UUID id : g.accounts()) {
                    ps.setObject(1, id);
                    ps.setInt(2, Math.floorMod(id.toString().hashCode(), partitionCount));
                    ps.setInt(3, perAccount);
                    ps.addBatch();
                    if (++batched % 5000 == 0) {
                        ps.executeBatch();
                    }
                }
            }
            ps.executeBatch();
        }
        Db.exec(c, "insert into account (id, owner_name, balance_cents, created_at, updated_at, event_seq) "
                + "select id, 'perf', " + openingBalance + " + 100 * n, localtimestamp, localtimestamp, n "
                + "from perf_accounts");
        Db.exec(c, "create temp table perf_tx on commit drop as select gen_random_uuid() as tx, a.id as account, "
                + "a.pkey, v, localtimestamp - interval '1 hour' + (v * interval '1 millisecond') as created "
                + "from perf_accounts a, generate_series(1, a.n) v");
        Db.exec(c, "insert into account_transaction (id, account_id, account_seq, type, amount_cents, "
                + "resulting_balance_cents, created_at) select tx, account, v, 'DEPOSIT', 100, "
                + openingBalance + " + 100 * v, created from perf_tx");
        Db.exec(c, "insert into outbox_event (id, aggregate_type, aggregate_id, aggregate_version, event_type, payload, "
                + "headers, status, attempts, occurred_at, created_at, updated_at, partition_key, is_head) "
                + "select gen_random_uuid(), 'Account', account::text, v, 'AccountTransactionRecorded', "
                + "json_build_object('transactionId', tx, 'accountId', account, 'accountSeq', v, 'type', 'DEPOSIT', "
                + "'amountCents', 100, 'resultingBalanceCents', " + openingBalance + " + 100 * v, 'occurredAt', "
                + "to_char(created, 'YYYY-MM-DD\"T\"HH24:MI:SS.MS\"Z\"'))::text, "
                + "json_build_object('business_tx_id', tx)::text, 'PENDING', 0, created, created, created, pkey, "
                // Versions start at 1 on accounts with no other event: version 1 is each one's head.
                + "v = 1 from perf_tx");
        Db.exec(c, "insert into outbox_aggregate_sequence (aggregate_type, aggregate_id, last_version) "
                + "select 'Account', id::text, n from perf_accounts");
        c.commit();
        c.setAutoCommit(true);
        Db.exec(c, "analyze outbox_event");
    }

    @Override
    public List<Map<String, Object>> ageRows(Connection c, int count) throws SQLException {
        List<Map<String, Object>> rows = Db.query(c, "select id, headers::jsonb ->> 'business_tx_id' as business_tx_id, "
                + "status from outbox_event where status in ('PUBLISHED', 'FAILED') order by random() limit " + count);
        List<String> ids = new ArrayList<>();
        for (Map<String, Object> row : rows) {
            ids.add("'" + row.get("id") + "'");
        }
        if (!ids.isEmpty()) {
            Db.exec(c, "update outbox_event set updated_at = updated_at - interval '400 days' where id in ("
                    + String.join(",", ids) + ")");
        }
        return rows;
    }
}
