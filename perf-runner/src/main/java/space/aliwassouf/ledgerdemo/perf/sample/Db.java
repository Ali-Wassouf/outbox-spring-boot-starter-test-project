package space.aliwassouf.ledgerdemo.perf.sample;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Direct JDBC to the lab's Postgres (host port PG_HOST_PORT, default 55432, not through Toxiproxy). */
public final class Db {

    static final String PORT = System.getenv().getOrDefault("PG_HOST_PORT", "55432");

    public static final String LEDGER = "ledger";
    public static final String CONSUMER = "ledger_consumer";

    private Db() {
    }

    public static Connection connect(String database) throws SQLException {
        Connection c = DriverManager.getConnection("jdbc:postgresql://localhost:" + PORT + "/" + database
                + "?ApplicationName=perf-runner", "ledger", "ledger");
        try (Statement s = c.createStatement()) {
            s.execute("set time zone 'UTC'");
        }
        return c;
    }

    public static List<Map<String, Object>> query(Connection c, String sql) throws SQLException {
        List<Map<String, Object>> rows = new ArrayList<>();
        try (Statement s = c.createStatement(); ResultSet rs = s.executeQuery(sql)) {
            int n = rs.getMetaData().getColumnCount();
            while (rs.next()) {
                Map<String, Object> row = new LinkedHashMap<>();
                for (int i = 1; i <= n; i++) {
                    Object v = rs.getObject(i);
                    if (v instanceof java.sql.Timestamp ts) {
                        v = ts.toInstant().toEpochMilli();
                    } else if (v instanceof java.util.UUID u) {
                        v = u.toString();
                    } else if (v instanceof java.math.BigDecimal bd) {
                        v = bd.doubleValue();
                    }
                    row.put(rs.getMetaData().getColumnLabel(i), v);
                }
                rows.add(row);
            }
        }
        return rows;
    }

    public static long scalar(Connection c, String sql) throws SQLException {
        try (Statement s = c.createStatement(); ResultSet rs = s.executeQuery(sql)) {
            return rs.next() ? rs.getLong(1) : 0;
        }
    }

    public static void exec(Connection c, String sql) throws SQLException {
        try (Statement s = c.createStatement()) {
            s.execute(sql);
        }
    }

    /** Postgres clock minus host clock, in microseconds, with half the round trip as the error. */
    public static long[] clockOffsetUs(Connection c) throws SQLException {
        try (Statement s = c.createStatement()) {
            long best = Long.MAX_VALUE;
            long offset = 0;
            for (int i = 0; i < 5; i++) {
                long before = space.aliwassouf.ledgerdemo.perf.load.LoadGenerator.nowUs();
                long pg;
                try (ResultSet rs = s.executeQuery("select (extract(epoch from clock_timestamp()) * 1000000)::bigint")) {
                    rs.next();
                    pg = rs.getLong(1);
                }
                long after = space.aliwassouf.ledgerdemo.perf.load.LoadGenerator.nowUs();
                if (after - before < best) {
                    best = after - before;
                    offset = pg - (before + after) / 2;
                }
            }
            return new long[]{offset, best / 2};
        }
    }
}
