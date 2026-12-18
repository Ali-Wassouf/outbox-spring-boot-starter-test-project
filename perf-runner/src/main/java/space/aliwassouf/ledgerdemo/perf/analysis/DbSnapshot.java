package space.aliwassouf.ledgerdemo.perf.analysis;

import space.aliwassouf.ledgerdemo.perf.sample.Db;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The three independent records the oracles compare (section 3): what the business committed
 * (account_transaction), what the outbox recorded (outbox_event) and what the consumer received
 * (received_event), plus the final balances.
 */
public final class DbSnapshot {

    public record Tx(UUID id, UUID account, String type, long amount, long resulting, long createdMs) {
    }

    public record Oe(UUID id, String agg, long version, String status, int attempts, UUID btx, long createdMs,
            long updatedMs) {
    }

    public record Re(long seq, UUID eventId, UUID btx, UUID account, long version, String type, long amount,
            long resulting, long kafkaTsMs, long receivedMs, String outcome) {
    }

    /**
     * One row of the H1 audit trail (outbox_event_audit): a state change of one outbox row as the
     * database recorded it. Times are epoch microseconds; {@code dbTimeUs} is the database's
     * clock_timestamp() at the write, so every audit time is on one clock whatever the replicas'
     * clocks say. Status/attempts/locked_by/... are the row's values after the change (before it,
     * for a delete); {@code oldStatus} is the status before.
     */
    public record Audit(long auditId, UUID eventId, char op, String oldStatus, String newStatus, int attempts,
            String lockedBy, long processingStartedAtUs, long nextRetryAtUs, String agg, long version,
            long dbTimeUs, long txid) {
    }

    private static final Pattern BTX = Pattern.compile("\"business_tx_id\"\\s*:\\s*\"([^\"]+)\"");

    public final List<Tx> tx = new ArrayList<>();
    public final List<Oe> oe = new ArrayList<>();
    public final List<Re> re = new ArrayList<>();
    public final Map<UUID, Long> balances = new HashMap<>();
    /** The audit trail, in audit_id order; empty when the scenario ran without the trigger. */
    public final List<Audit> audit = new ArrayList<>();
    public boolean auditEnabled;
    /** outbox_event has the head marker column (outbox library with L9's head-marker claim). */
    public boolean headColumn;
    /**
     * C22: aggregates whose unfinished events don't have exactly one head marked, their lowest
     * version: {aggregate_id, unfinished, marked, lowest version, lowest marked version (-1 for none)}.
     */
    public final List<Object[]> brokenHeads = new ArrayList<>();
    /** Postgres clock minus the runner's clock, ms, to put host-timed records (faults) on audit time. */
    public long dbMinusHostMs;

    public static DbSnapshot load() throws SQLException {
        DbSnapshot s = new DbSnapshot();
        try (Connection c = Db.connect(Db.LEDGER)) {
            c.setAutoCommit(false);
            stream(c, "select id, account_id, type, amount_cents, resulting_balance_cents, created_at "
                    + "from account_transaction", rs -> s.tx.add(new Tx(rs.getObject(1, UUID.class),
                    rs.getObject(2, UUID.class), rs.getString(3), rs.getLong(4), rs.getLong(5), ms(rs.getTimestamp(6)))));
            stream(c, "select id, aggregate_id, aggregate_version, status, attempts, headers, created_at, updated_at "
                    + "from outbox_event", rs -> {
                String headers = rs.getString(6);
                UUID btx = null;
                if (headers != null) {
                    Matcher m = BTX.matcher(headers);
                    if (m.find()) {
                        btx = UUID.fromString(m.group(1));
                    }
                }
                s.oe.add(new Oe(rs.getObject(1, UUID.class), rs.getString(2), rs.getLong(3), rs.getString(4),
                        rs.getInt(5), btx, ms(rs.getTimestamp(7)), ms(rs.getTimestamp(8))));
            });
            loadHeads(c, s);
            stream(c, "select id, balance_cents from account",
                    rs -> s.balances.put(rs.getObject(1, UUID.class), rs.getLong(2)));
            c.commit();
            s.dbMinusHostMs = Db.clockOffsetUs(c)[0] / 1000;
            c.setAutoCommit(true);
            loadAudit(c, s);
        }
        try (Connection c = Db.connect(Db.CONSUMER)) {
            c.setAutoCommit(false);
            stream(c, "select arrival_seq, outbox_event_id, business_tx_id, account_id, aggregate_version, type, "
                    + "amount_cents, resulting_balance_cents, kafka_ts, received_at, outcome from received_event "
                    + "order by arrival_seq", rs -> s.re.add(new Re(rs.getLong(1), rs.getObject(2, UUID.class),
                    rs.getObject(3, UUID.class), rs.getObject(4, UUID.class), rs.getLong(5), rs.getString(6),
                    rs.getLong(7), rs.getLong(8), ms(rs.getTimestamp(9)), ms(rs.getTimestamp(10)), rs.getString(11))));
            c.commit();
        }
        return s;
    }

    /** C22: the head marker of every aggregate with unfinished events, if the column exists. */
    static void loadHeads(Connection c, DbSnapshot s) throws SQLException {
        try (Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("select exists (select 1 from information_schema.columns "
                     + "where table_name = 'outbox_event' and column_name = 'is_head')")) {
            s.headColumn = rs.next() && rs.getBoolean(1);
        }
        if (!s.headColumn) {
            return;
        }
        stream(c, "select aggregate_id, count(*), count(*) filter (where is_head), min(aggregate_version), "
                + "coalesce(min(aggregate_version) filter (where is_head), -1) from outbox_event "
                + "where status in ('PENDING', 'PROCESSING') group by aggregate_type, aggregate_id "
                + "having count(*) filter (where is_head) <> 1 "
                + "or min(aggregate_version) <> coalesce(min(aggregate_version) filter (where is_head), -1)",
                rs -> s.brokenHeads.add(new Object[] {rs.getString(1), rs.getLong(2), rs.getLong(3), rs.getLong(4),
                        rs.getLong(5)}));
    }

    /** Reads outbox_event_audit if the perf migration created it (H1). */
    public static void loadAudit(Connection c, DbSnapshot s) throws SQLException {
        boolean exists;
        try (Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("select to_regclass('outbox_event_audit') is not null")) {
            exists = rs.next() && rs.getBoolean(1);
        }
        s.auditEnabled = exists;
        if (!exists) {
            return;
        }
        boolean auto = c.getAutoCommit();
        c.setAutoCommit(false);
        stream(c, "select audit_id, event_id, op, old_status, new_status, coalesce(attempts, 0), locked_by, "
                + "coalesce((extract(epoch from processing_started_at) * 1000000)::bigint, 0), "
                + "coalesce((extract(epoch from next_retry_at) * 1000000)::bigint, 0), aggregate_id, "
                + "coalesce(aggregate_version, 0), (extract(epoch from db_time) * 1000000)::bigint, txid "
                + "from outbox_event_audit order by audit_id", rs -> s.audit.add(new Audit(rs.getLong(1),
                rs.getObject(2, UUID.class), rs.getString(3).charAt(0), rs.getString(4), rs.getString(5), rs.getInt(6),
                rs.getString(7), rs.getLong(8), rs.getLong(9), rs.getString(10), rs.getLong(11), rs.getLong(12),
                rs.getLong(13))));
        c.commit();
        c.setAutoCommit(auto);
    }

    interface RowHandler {
        void handle(ResultSet rs) throws SQLException;
    }

    private static void stream(Connection c, String sql, RowHandler handler) throws SQLException {
        try (Statement st = c.createStatement()) {
            st.setFetchSize(20_000);
            try (ResultSet rs = st.executeQuery(sql)) {
                while (rs.next()) {
                    handler.handle(rs);
                }
            }
        }
    }

    private static long ms(Timestamp ts) {
        return ts == null ? 0 : ts.getTime();
    }
}
