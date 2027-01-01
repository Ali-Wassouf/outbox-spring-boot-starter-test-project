package space.aliwassouf.ledgerdemo.perf.sample;

import java.sql.Connection;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The claim query panel's database side (L9): the pg_stat_statements row of the library's claim
 * statement (it starts with the comment {@code /* outbox_claim *}{@code /}), its generic plan
 * ({@code EXPLAIN (GENERIC_PLAN)}, PostgreSQL 16) and {@code EXPLAIN (ANALYZE, BUFFERS)} of the same
 * text with its parameters filled in from their context (status, partition range, limit, time).
 * pg_stat_statements replaces every constant with $n, so the filling is a heuristic; when a
 * parameter can't be placed the ANALYZE plan is left out and the caller falls back.
 */
public final class ClaimQueryProbe {

    public static final String MARKER = "outbox_claim";
    private static final Pattern PARAM = Pattern.compile("\\$(\\d+)");

    private ClaimQueryProbe() {
    }

    public static Map<String, Object> capture(Connection c, int batchSize, int partitionCount) {
        return capture(c, MARKER, batchSize, partitionCount);
    }

    /** @param marker the comment that starts the library's claim statement (the adapter's claimStatementMarker) */
    public static Map<String, Object> capture(Connection c, String marker, int batchSize, int partitionCount) {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("capturedAt", System.currentTimeMillis());
        try {
            List<Map<String, Object>> rows = Db.query(c, "select calls, round(total_exec_time::numeric, 1) as total_ms, "
                    + "round(mean_exec_time::numeric, 3) as mean_ms, round(max_exec_time::numeric, 3) as max_ms, "
                    + "round(stddev_exec_time::numeric, 3) as stddev_ms, rows, shared_blks_hit, shared_blks_read, query "
                    + "from pg_stat_statements where query like '%" + marker.replace("'", "''") + "%' "
                    + "and query not ilike 'explain%' and query not ilike 'prepare%' "
                    + "and dbid = (select oid from pg_database where datname = current_database()) "
                    + "order by calls desc limit 3");
            if (rows.isEmpty()) {
                out.put("found", false);
                out.put("note", "no statement containing /* " + marker + " */ in pg_stat_statements "
                        + "(library before L9, or no poll yet)");
                return out;
            }
            Map<String, Object> top = new LinkedHashMap<>(rows.get(0));
            String query = String.valueOf(top.remove("query"));
            double calls = Math.max(1, ((Number) top.get("calls")).doubleValue());
            top.put("rows_per_call", Math.round(((Number) top.get("rows")).doubleValue() / calls * 100) / 100.0);
            top.put("blocks_per_call", Math.round((((Number) top.get("shared_blks_hit")).doubleValue()
                    + ((Number) top.get("shared_blks_read")).doubleValue()) / calls * 10) / 10.0);
            out.put("found", true);
            out.put("statement", top);
            out.put("query", query);
            out.put("otherStatements", rows.size() - 1);
            try {
                out.put("genericPlan", plan(c, "explain (generic_plan) " + query));
            } catch (Exception e) {
                out.put("genericPlanError", e.getMessage());
            }
            String filled = fill(query, batchSize, partitionCount);
            if (filled == null) {
                out.put("analyzeNote", "parameters could not be placed from their context");
            } else {
                out.put("filledQuery", filled);
                try {
                    out.put("analyzePlan", plan(c, "explain (analyze, buffers) " + filled));
                } catch (Exception e) {
                    out.put("analyzeError", e.getMessage());
                }
            }
        } catch (Exception e) {
            out.put("found", false);
            out.put("error", e.toString());
        }
        return out;
    }

    /** Runs an EXPLAIN in a transaction that is rolled back (the claim locks rows). */
    public static String plan(Connection c, String sql) throws Exception {
        boolean auto = c.getAutoCommit();
        c.setAutoCommit(false);
        try {
            Db.exec(c, "set local statement_timeout = '60s'");
            StringBuilder sb = new StringBuilder();
            for (Map<String, Object> row : Db.query(c, sql)) {
                sb.append(row.values().iterator().next()).append('\n');
            }
            return sb.toString();
        } finally {
            c.rollback();
            c.setAutoCommit(auto);
        }
    }

    /**
     * Replaces each $n with a value chosen from the text before it: a status comparison gets
     * 'PENDING' (a second status in the same list 'PROCESSING'), a partition_key bound 0 or
     * partitionCount - 1, LIMIT the batch size, a time column localtimestamp, aggregate_type
     * 'Account'. Returns null if any parameter's context is not recognised.
     */
    public static String fill(String query, int batchSize, int partitionCount) {
        Matcher m = PARAM.matcher(query);
        StringBuilder sb = new StringBuilder();
        List<String> statusesInList = new ArrayList<>();
        int last = 0;
        while (m.find()) {
            String before = query.substring(Math.max(0, m.start() - 80), m.start()).toLowerCase().replaceAll("\\s+", " ");
            String value = valueFor(before, batchSize, partitionCount, statusesInList);
            if (value == null) {
                return null;
            }
            sb.append(query, last, m.start()).append(value);
            last = m.end();
        }
        sb.append(query.substring(last));
        return sb.toString();
    }

    private static String valueFor(String before, int batchSize, int partitionCount, List<String> statusesInList) {
        String tail = before.trim();
        if (tail.endsWith("limit") || tail.endsWith("fetch first") || tail.endsWith("fetch next")) {
            return String.valueOf(batchSize);
        }
        int column = lastColumn(tail);
        String near = column < 0 ? "" : tail.substring(column);
        if (near.startsWith("partition_key")) {
            if (near.matches("partition_key\\s*(>=|>|=)\\s*") || near.matches("partition_key between\\s*")) {
                return "0";
            }
            return String.valueOf(partitionCount - 1);
        }
        if (near.startsWith("status")) {
            if (near.contains("in (") || near.contains("in(") || near.contains(",")) {
                String v = statusesInList.isEmpty() ? "'PENDING'" : "'PROCESSING'";
                statusesInList.add(v);
                return v;
            }
            return "'PENDING'";
        }
        if (near.startsWith("aggregate_type")) {
            return "'Account'";
        }
        if (near.matches("[a-z_]*(_at|now|time)\\b.*")) {
            return "localtimestamp";
        }
        if (tail.endsWith("<=") || tail.endsWith("<") || tail.endsWith(">=") || tail.endsWith(">")) {
            return "localtimestamp";
        }
        return null;
    }

    /** Start of the last column-like identifier (name before an operator) in the context. */
    private static int lastColumn(String tail) {
        Matcher m = Pattern.compile("([a-z_]+\\.)?(partition_key|status|aggregate_type|next_retry_at|created_at|"
                + "updated_at|processing_started_at|now|[a-z_]+_at)\\b").matcher(tail);
        int start = -1;
        while (m.find()) {
            start = m.start(2);
        }
        return start;
    }
}
