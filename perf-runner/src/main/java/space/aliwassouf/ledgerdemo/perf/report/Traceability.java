package space.aliwassouf.ledgerdemo.perf.report;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Section 9 of the plan, with this run's verdicts filled in. */
public final class Traceability {

    private static final String[][] ROWS = {
            {"L1", "Graceful shutdown mid-batch counted as failed attempts", "Library fix", "S7,S16", "C6"},
            {"L2", "Batch shares one claim time: rows reaped while waiting in memory", "Library fix", "S6", "C4,C5,C6"},
            {"L3", "Reaper ignored max-retry-duration", "Library fix", "S10", "C7"},
            {"L4", "Outbox shared the app's TaskScheduler; heartbeat starved", "Library fix", "S15", "C8"},
            {"L5", "Per-aggregate counter row lock: serialization and deadlocks", "Library fix or docs + /perf/multi-publish", "S11", "C9"},
            {"L6", "Unbounded growth of FAILED rows, sequences, relay_instance; no cleanup index", "Library fix", "S8,S14", "C10"},
            {"L7", "Poll interval caps throughput under backlog and per-aggregate rate", "Prediction", "S1,S4,S13", "model"},
            {"L8", "Every time value from the local JVM clock: a skewed replica reaps live claims, double-claims, retries early",
                    "Library fix: OutboxClock (database clock by default)", "S19", "C21,C12,C15,C6"},
            {"L9", "Claim query slows down with a deep backlog on a few aggregates", "Library fix: native claim query",
                    "S23", "claim p99, drain model, EXPLAIN"},
            {"L10", "Graceful shutdown leaves claimed rows until the visibility timeout",
                    "Library fix: release claims on stop (shutdown-grace-period)", "S7,S25", "C19"},
            {"L11", "No supported way to requeue FAILED events", "Library: OutboxAdministration.requeueFailed",
                    "S26", "C1,C3 after recovery; requeued/skipped"},
            {"B1", "Fixed build installed as 1.0.0 would replace the release", "1.1.0-SNAPSHOT, outbox.version", "provenance,S16", "check 1"},
            {"B2", "Dockerfile built inside the image, could only use Central", "Host-built jars, runtime-only images", "provenance", "checks 4,5"},
            {"B3", "Manual vendoring of ~/.m2", "install-library.sh, vendoring deleted", "provenance", "checks 2,3"},
            {"B4", "No record of which build a run used", "build-info.json, provenance banner", "provenance", "banner"},
            {"T1", "Migrations from an old library version", "New migrations + OutboxDdlDriftTest", "all", "services start"},
            {"T2", "Crash test set visibility without handler timeout", "Timeouts always set together", "S8", "starts"},
            {"T3", "Ordering checked by sequence_number", "aggregate_version header + consumer rule", "all", "C3"},
            {"T4", "No business transaction id end to end", "business_tx_id", "all", "C1,C2,C11"},
            {"T5", "Producer delivery timeout longer than the handler's wait", "Producer settings + startup check", "S12", "C5"},
            {"T6", "No-double-processing check could never fail", "Every delivery stored; C2/C11", "all", "C11"},
            {"T7", "Instance check failed after any restart", "Live instances only", "S8", "C8"},
            {"T8", "Lost vs dead-lettered not distinguished", "Per-event comparison aware of FAILED", "S5", "C1"},
            {"T9", "Closed-model curl load, no latency", "Open-model Java load generator", "all", "latency from intended time"},
            {"T10", "Hikari pool shared by HTTP and relay", "Hikari metrics, pool-size variant", "S2", "bottleneck panel"},
            {"T11", "Single-threaded consumer, 3 partitions", "Concurrency 12, 12 partitions, S0", "S0,S2", "bottleneck panel"},
            {"T12", "nginx one worker", "worker_processes auto, direct mode", "S2", "bottleneck panel"},
            {"T13", "Leftover data, no resource limits", "Fresh state, limits, pinned images", "all", "spread"},
            {"T14", "No chaos for the downstream", "Chaos transport, faults, Toxiproxy", "S5,S6,S7,S9,S10,S12", "invariants"},
            {"T15", "L5 unreachable through the API", "/perf/multi-publish", "S11", "C9"},
            {"T16", "No timeline", "Tracing, samplers, charts, animation", "all", "report"},
    };

    private Traceability() {
    }

    @SuppressWarnings("unchecked")
    public static List<Map<String, Object>> table(List<Map<String, Object>> scenarios) {
        Map<String, String> verdicts = new LinkedHashMap<>();
        for (Map<String, Object> s : scenarios) {
            verdicts.put(String.valueOf(s.get("id")), String.valueOf(s.get("verdict")));
        }
        List<Map<String, Object>> rows = new ArrayList<>();
        for (String[] row : ROWS) {
            Map<String, Object> r = new LinkedHashMap<>();
            r.put("finding", row[0]);
            r.put("summary", row[1]);
            r.put("change", row[2]);
            r.put("provenBy", row[3]);
            r.put("check", row[4]);
            List<String> ran = new ArrayList<>();
            String status = "not run";
            for (String sid : row[3].split(",")) {
                if (verdicts.containsKey(sid)) {
                    ran.add(sid + " " + verdicts.get(sid));
                    status = verdicts.get(sid).equals("FAIL") ? "FAIL" : status.equals("FAIL") ? "FAIL" : verdicts.get(sid);
                }
            }
            if (row[3].equals("all") && !verdicts.isEmpty()) {
                status = verdicts.containsValue("FAIL") ? "see scenarios" : "PASS";
            }
            if (row[3].startsWith("provenance")) {
                status = "see banner";
            }
            r.put("runs", ran);
            r.put("status", status);
            rows.add(r);
        }
        return rows;
    }
}
