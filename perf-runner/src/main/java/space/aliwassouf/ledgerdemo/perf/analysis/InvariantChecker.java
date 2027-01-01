package space.aliwassouf.ledgerdemo.perf.analysis;

import space.aliwassouf.ledgerdemo.perf.adapter.Feature;
import space.aliwassouf.ledgerdemo.perf.adapter.OutboxAdapter;
import space.aliwassouf.ledgerdemo.perf.adapter.OutboxAdapters;
import space.aliwassouf.ledgerdemo.perf.load.RequestRecord;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.zip.CRC32;

/**
 * Correctness oracles C1 to C11 (section 5), checked after every run whatever the scenario. Any
 * violation fails the scenario no matter how good the numbers are. The outbox's own status is
 * never trusted on its own: it is joined with the business table and the consumer's table on
 * business_tx_id, and with the trace for the causes of failures.
 *
 * <p>C1, C2, C3, C5 and C11 need only the message contract (business_tx_id, account_id,
 * account_seq) and the adapter's normalised outbox rows, so they hold for any library; order is
 * judged on the application's account_seq, never on a library's version column. Every other check
 * needs a {@link Feature} of the library, and is a SKIP with the reason when the adapter lacks it.
 */
public final class InvariantChecker {

    public static final Map<String, String> NAMES = new LinkedHashMap<>();

    static {
        NAMES.put("C1", "No loss: every committed transaction has one outbox row, received or FAILED for an injected reason");
        NAMES.put("C2", "No ghost events: no outbox or received event without a committed transaction");
        NAMES.put("C3", "Per-aggregate order at the consumer; every gap is a FAILED version");
        NAMES.put("C4", "One in flight per aggregate (no overlapping handler runs)");
        NAMES.put("C5", "No stale delivery: an older version never arrives after a newer one");
        NAMES.put("C6", "Attempts are honest: injected failures + reaper releases, nothing for a graceful stop");
        NAMES.put("C7", "The retry ceiling holds");
        NAMES.put("C8", "Partitions are covered; heartbeats on time");
        NAMES.put("C9", "Deadlocks behave as documented (none, or clean rollbacks)");
        NAMES.put("C10", "Bounded growth: relay_instance pruned, old rows cleaned up");
        NAMES.put("C11", "Balances match the events");
        NAMES.put("C12", "Exclusive claims: no claim starts inside another claim's entitlement (audit, database time)");
        NAMES.put("C15", "Backoff respected: no retry before next_retry_at and its backoff (audit, database time)");
        NAMES.put("C19", "Graceful release time: a stopped replica's rows are PENDING or terminal within grace + poll + margin");
        NAMES.put("C21", "No premature reaping: every reaper release at a claim age >= the visibility timeout (database time)");
        NAMES.put("C22", "Head markers: every aggregate with unfinished events ends with exactly one head, its lowest version");
    }

    /** Everything the checks need. */
    public static final class Input {
        public DbSnapshot db;
        public List<Map<String, Object>> trace = List.of();
        public long traceDrops;
        public List<RequestRecord> requests = List.of();
        public List<Map<String, Object>> dbSamples = List.of();
        public List<Map<String, Object>> nodeSamples = List.of();
        public List<Map<String, Object>> faults = List.of();
        public List<Map<String, Object>> agedRows = List.of();
        public Set<String> checked = Set.of();
        public boolean ordered = true;
        public double poisonRate;
        public Set<String> poisonTxIds = Set.of();
        public long openingBalance;
        public int partitionCount = 64;
        public double heartbeatTimeoutSec = 15;
        public double refreshSec = 10;
        public boolean cleanupEnabled;
        public long runStartMs;
        /** Audit-based checks (C12, C15, C19, C21); dbMinusHostMs and faults are filled in by check(). */
        public AuditChecks.Params audit = new AuditChecks.Params();
        /** Handler timeout, s: a failure up to this long after an outage window still has the outage as cause. */
        public double handlerTimeoutSec = 8;
        /** The library under test: which checks apply. */
        public OutboxAdapter adapter = OutboxAdapters.defaultAdapter();
    }

    /** The features each library-specific check needs (all of them; C10 needs either). */
    static final Map<String, List<Feature>> NEEDS = new LinkedHashMap<>();

    static {
        NEEDS.put("C3", List.of(Feature.PER_AGGREGATE_ORDER));
        NEEDS.put("C5", List.of(Feature.PER_AGGREGATE_ORDER));
        NEEDS.put("C6", List.of(Feature.ATTEMPTS, Feature.RELAY_TRACE));
        NEEDS.put("C7", List.of(Feature.ATTEMPTS));
        NEEDS.put("C8", List.of(Feature.PARTITIONS));
        NEEDS.put("C12", List.of(Feature.CLAIM_OWNERSHIP));
        NEEDS.put("C15", List.of(Feature.RETRY_BACKOFF));
        NEEDS.put("C19", List.of(Feature.GRACEFUL_RELEASE));
        NEEDS.put("C21", List.of(Feature.CLAIM_OWNERSHIP));
        NEEDS.put("C22", List.of(Feature.HEAD_MARKER));
    }

    /** Why the library can't be graded on {@code id}, or null when it can. */
    public static String unsupportedReason(OutboxAdapter adapter, String id) {
        return unsupported(adapter, id);
    }

    static String unsupported(OutboxAdapter adapter, String id) {
        if (id.equals("C10")) {
            return adapter.has(Feature.PARTITIONS) || adapter.has(Feature.CLEANUP) ? null
                    : adapter.name() + " has neither an instance table (PARTITIONS) nor cleanup (CLEANUP)";
        }
        for (Feature f : NEEDS.getOrDefault(id, List.of())) {
            if (!adapter.has(f)) {
                return adapter.name() + " does not claim " + f + " (" + f.meaning() + ")";
            }
        }
        return null;
    }

    private final Input in;
    private final Map<String, Map<String, Object>> results = new LinkedHashMap<>();

    // trace indexes
    private final Map<UUID, int[]> traceCounts = new HashMap<>(); // failures, skipped marks, reaped
    private final Set<UUID> faultedEvents = new HashSet<>();
    private final Set<String> lateSends = new HashSet<>();
    private final Map<String, Map<Long, DbSnapshot.Oe>> oeByAgg = new HashMap<>();
    private final Map<UUID, List<DbSnapshot.Oe>> oeByBtx = new HashMap<>();
    private final Map<UUID, DbSnapshot.Tx> txById = new HashMap<>();
    /** Business transactions by account and account_seq (message contract). */
    private final Map<UUID, Map<Long, DbSnapshot.Tx>> txBySeq = new HashMap<>();
    /** LATE_SEND trace entries (library version) as account#account_seq. */
    private final Set<String> lateSendSeqs = new HashSet<>();
    private AuditChecks audit;

    public InvariantChecker(Input input) {
        this.in = input;
        for (Map<String, Object> e : in.trace) {
            Object id = e.get("id");
            if (id == null) {
                continue;
            }
            String ph = String.valueOf(e.get("ph"));
            UUID uuid;
            try {
                uuid = UUID.fromString(String.valueOf(id));
            } catch (IllegalArgumentException ex) {
                continue;
            }
            int[] c = traceCounts.computeIfAbsent(uuid, k -> new int[3]);
            switch (ph) {
                case "HANDLER_FAILED", "HANDLER_TIMEOUT" -> {
                    c[0]++;
                    faultedEvents.add(uuid);
                }
                case "HANDLER_HANG" -> {
                    faultedEvents.add(uuid);
                    if (Boolean.TRUE.equals(e.get("ignoresInterrupt"))) {
                        c[0]++; // the relay times it out: one attempt, but the handler itself never sees it
                    }
                }
                case "MARK_SKIPPED" -> {
                    String stage = String.valueOf(e.get("stage"));
                    if (stage.equals("retry") || stage.equals("failed")) {
                        c[1]++;
                    }
                }
                case "REAPED" -> {
                    c[2]++;
                    faultedEvents.add(uuid);
                }
                case "LATE_SEND" -> lateSends.add(e.get("agg") + "#" + e.get("v"));
                default -> {
                }
            }
        }
        for (DbSnapshot.Oe o : in.db.oe) {
            oeByAgg.computeIfAbsent(o.agg(), k -> new HashMap<>()).put(o.version(), o);
            if (o.btx() != null) {
                oeByBtx.computeIfAbsent(o.btx(), k -> new ArrayList<>()).add(o);
            }
        }
        for (DbSnapshot.Tx t : in.db.tx) {
            txById.put(t.id(), t);
            txBySeq.computeIfAbsent(t.account(), k -> new HashMap<>()).put(t.seq(), t);
        }
        // The trace names the library's version; C5 compares account_seq: translate through the row.
        for (String late : lateSends) {
            int hash = late.lastIndexOf('#');
            String agg = late.substring(0, hash);
            DbSnapshot.Oe o = oeByAgg.getOrDefault(agg, Map.of()).get(Long.parseLong(late.substring(hash + 1)));
            DbSnapshot.Tx t = o == null || o.btx() == null ? null : txById.get(o.btx());
            lateSendSeqs.add(t == null ? late : agg + "#" + t.seq());
        }
    }

    /** The outbox row of the account's event with this account_seq, or null. */
    private DbSnapshot.Oe rowOf(UUID account, long seq) {
        DbSnapshot.Tx t = txBySeq.getOrDefault(account, Map.of()).get(seq);
        List<DbSnapshot.Oe> rows = t == null ? null : oeByBtx.get(t.id());
        return rows == null ? null : rows.get(0);
    }

    public Map<String, Map<String, Object>> check() {
        if (in.db.auditEnabled) {
            in.audit.dbMinusHostMs = in.db.dbMinusHostMs;
            in.audit.faults = in.faults;
            audit = new AuditChecks(in.db.audit, in.audit);
        }
        c1c2();
        if (unsupported(in.adapter, "C3") != null) {
            skip("C3", unsupported(in.adapter, "C3"));
            skip("C5", unsupported(in.adapter, "C5"));
        } else if (in.ordered) {
            c3c5();
        } else {
            skip("C3", "ordering NONE: order is not guaranteed, so not checked");
            skip("C5", "ordering NONE: order is not guaranteed, so not checked");
        }
        skip("C4", "needs exact timing: checked by perf-embedded (S1, S6, S9)");
        gated("C6", this::c6);
        gated("C7", this::c7);
        gated("C8", this::c8);
        c9();
        gated("C10", this::c10);
        c11();
        gated("C22", this::c22);
        auditChecks();
        for (String id : NAMES.keySet()) {
            Map<String, Object> r = results.get(id);
            if (r != null && !in.checked.contains(id) && !"SKIP".equals(r.get("status"))) {
                r.put("status", Verdict.INFO.name());
                r.put("note", "not an invariant of this scenario; reported only");
            }
        }
        Map<String, Map<String, Object>> ordered = new LinkedHashMap<>();
        for (String id : NAMES.keySet()) {
            ordered.put(id, results.get(id));
        }
        return ordered;
    }

    /** Runs the check, or records it as SKIP when the library lacks what it needs. */
    private void gated(String id, Runnable check) {
        String why = unsupported(in.adapter, id);
        if (why != null) {
            skip(id, why);
        } else {
            check.run();
        }
    }

    // ---------------------------------------------------------------- C1, C2

    private void c1c2() {
        Map<UUID, Set<UUID>> receivedEventsByBtx = new HashMap<>();
        for (DbSnapshot.Re r : in.db.re) {
            if (r.btx() != null) {
                Set<UUID> ids = receivedEventsByBtx.computeIfAbsent(r.btx(), k -> new HashSet<>());
                if (r.eventId() != null) {
                    ids.add(r.eventId());
                }
            }
        }
        Set<UUID> aged = new HashSet<>();
        for (Map<String, Object> row : in.agedRows) {
            if (row.get("business_tx_id") != null) {
                aged.add(UUID.fromString(String.valueOf(row.get("business_tx_id"))));
            }
        }
        // A library that deletes a row once it is delivered leaves no row for a received event.
        boolean retainsRows = in.adapter.has(Feature.RETAINS_ROWS);

        Check c1 = new Check("C1");
        long received = 0;
        long failedInjected = 0;
        long failedOutage = 0;
        long requeuedDelivered = 0;
        long cleaned = 0;
        List<long[]> outages = outageWindows();
        for (DbSnapshot.Tx t : in.db.tx) {
            List<DbSnapshot.Oe> rows = oeByBtx.get(t.id());
            if (rows == null) {
                if (aged.contains(t.id())) {
                    cleaned++;
                    continue;
                }
                if (!retainsRows && receivedEventsByBtx.containsKey(t.id())) {
                    received++;
                    continue;
                }
                c1.violation("transaction " + t.id() + " (" + t.type() + ") has no outbox row: lost", t.createdMs() * 1000,
                        t.account().toString(), null);
                continue;
            }
            if (rows.size() > 1) {
                c1.violation("transaction " + t.id() + " has " + rows.size() + " outbox rows", t.createdMs() * 1000,
                        t.account().toString(), null);
            }
            DbSnapshot.Oe o = rows.get(0);
            if (receivedEventsByBtx.containsKey(t.id())) {
                received++;
                if (audit != null && audit.requeued.contains(o.id())) {
                    requeuedDelivered++; // FAILED, requeued (L11), then delivered: delivered
                }
            } else if ("FAILED".equals(o.status())) {
                if (faultedEvents.contains(o.id()) || poisoned(t.id().toString())) {
                    failedInjected++;
                } else if (audit != null && audit.failedDuring(o.id(), outages)) {
                    failedOutage++; // its last failure was inside an injected downstream outage (S26)
                } else {
                    c1.violation("v" + o.version() + " FAILED without an injected or observed cause", o.updatedMs() * 1000,
                            o.agg(), o.version());
                }
            } else {
                c1.violation("v" + o.version() + " never received, outbox status " + o.status()
                        + ("PUBLISHED".equals(o.status()) ? " (marked published but lost on the way)" : " (stuck)"),
                        o.createdMs() * 1000, o.agg(), o.version());
            }
        }
        c1.detail = in.db.tx.size() + " transactions: " + received + " received"
                + (requeuedDelivered > 0 ? " (" + requeuedDelivered + " of them after a requeue)" : "") + ", " + failedInjected
                + " FAILED for an injected reason" + (failedOutage > 0 ? ", " + failedOutage
                + " FAILED during an injected outage (audit)" : "") + (cleaned > 0 ? ", " + cleaned + " cleaned up after aging" : "");
        c1.count("transactions", in.db.tx.size()).count("received", received).count("failedInjected", failedInjected)
                .count("failedOutage", failedOutage).count("requeuedDelivered", requeuedDelivered);
        c1.done();

        Check c2 = new Check("C2");
        for (DbSnapshot.Oe o : in.db.oe) {
            if (o.btx() == null || !txById.containsKey(o.btx())) {
                c2.violation("outbox row v" + o.version() + " has no committed transaction (" + o.btx() + ")",
                        o.createdMs() * 1000, o.agg(), o.version());
            }
        }
        for (DbSnapshot.Re r : in.db.re) {
            if (r.btx() == null || !txById.containsKey(r.btx())) {
                c2.violation("received v" + r.version() + " has no committed transaction", r.receivedMs() * 1000,
                        r.account().toString(), r.version());
            }
        }
        for (Map.Entry<UUID, Set<UUID>> e : receivedEventsByBtx.entrySet()) {
            if (e.getValue().size() > 1) {
                c2.violation("transaction " + e.getKey() + " received under " + e.getValue().size()
                        + " different outbox_event_ids", 0, null, null);
            }
        }
        long conflicts = in.requests.stream().filter(r -> r.status() == 409).count();
        c2.detail = "outbox rows " + in.db.oe.size() + ", deliveries " + in.db.re.size() + ", 409 rollbacks " + conflicts;
        c2.count("rollbacks409", conflicts);
        c2.done();
    }

    /** Host-time windows of injected downstream outages (Kafka cut or toxic), plus a handler timeout and margin. */
    private List<long[]> outageWindows() {
        List<long[]> windows = new ArrayList<>();
        for (Map<String, Object> f : in.faults) {
            String type = String.valueOf(f.get("type"));
            if ((type.equals("cut") || type.equals("toxic")) && "kafka".equals(String.valueOf(f.get("target")))
                    && f.get("t") instanceof Number start) {
                long end = f.get("end") instanceof Number e ? e.longValue() : start.longValue();
                windows.add(new long[]{start.longValue(), end + (long) ((in.handlerTimeoutSec + 5) * 1000)});
            }
        }
        return windows;
    }

    private boolean poisoned(String btx) {
        if (in.poisonTxIds.contains(btx)) {
            return true;
        }
        if (in.poisonRate <= 0) {
            return false;
        }
        CRC32 crc = new CRC32();
        crc.update(("poison:" + btx).getBytes(StandardCharsets.UTF_8));
        return crc.getValue() % 1_000_000 < Math.round(in.poisonRate * 1_000_000);
    }

    // ---------------------------------------------------------------- C3, C5

    private void c3c5() {
        Check c3 = new Check("C3");
        Check c5 = new Check("C5");
        Map<UUID, List<DbSnapshot.Re>> byAccount = new HashMap<>();
        for (DbSnapshot.Re r : in.db.re) {
            byAccount.computeIfAbsent(r.account(), k -> new ArrayList<>()).add(r);
        }
        long gaps = 0;
        long documented = 0;
        long duplicates = 0;
        for (Map.Entry<UUID, List<DbSnapshot.Re>> e : byAccount.entrySet()) {
            String agg = e.getKey().toString();
            Set<Long> seen = new HashSet<>();
            long maxFirst = 0;
            long maxAny = 0;
            for (DbSnapshot.Re r : e.getValue()) {
                long v = r.version();
                if (!seen.contains(v)) {
                    if (v < maxFirst) {
                        c3.violation("v" + v + " first arrived after v" + maxFirst, r.receivedMs() * 1000, agg, v);
                    } else if (v > maxFirst + 1) {
                        for (long u = maxFirst + 1; u < v; u++) {
                            if (seen.contains(u)) {
                                continue;
                            }
                            DbSnapshot.Oe o = rowOf(e.getKey(), u);
                            gaps++;
                            if (o == null || !"FAILED".equals(o.status())) {
                                c3.violation("gap at v" + u + " before v" + v + " but v" + u + " is "
                                        + (o == null ? "missing" : o.status()), r.receivedMs() * 1000, agg, u);
                            }
                        }
                    }
                    seen.add(v);
                    maxFirst = Math.max(maxFirst, v);
                } else {
                    duplicates++;
                }
                if (v < maxAny) {
                    if (lateSendSeqs.contains(agg + "#" + v)) {
                        documented++;
                    } else {
                        c5.violation("v" + v + " arrived after v" + maxAny + " had already arrived", r.receivedMs() * 1000,
                                agg, v);
                    }
                }
                maxAny = Math.max(maxAny, v);
            }
        }
        c3.detail = byAccount.size() + " accounts, " + gaps + " gap versions (all must be FAILED), " + duplicates
                + " duplicate deliveries";
        c3.count("gaps", gaps).count("duplicates", duplicates);
        c3.done();
        c5.detail = documented > 0 ? documented + " late copies from hangs that ignore interrupts (documented behaviour)"
                : "no older version arrived after a newer one";
        c5.count("documentedLateCopies", documented);
        c5.done();
    }

    // ---------------------------------------------------------------- C6

    private void c6() {
        Check c6 = new Check("C6");
        long wasted = 0;
        long under = 0;
        long failures = 0;
        long reaped = 0;
        for (DbSnapshot.Oe o : in.db.oe) {
            int[] c = traceCounts.getOrDefault(o.id(), new int[3]);
            int expected = Math.max(0, c[0] - c[1]) + c[2];
            failures += c[0];
            reaped += c[2];
            if (o.attempts() > expected) {
                wasted += o.attempts() - expected;
                c6.violation("attempts " + o.attempts() + " but only " + expected + " explained (" + c[0]
                        + " failures, " + c[2] + " reaper releases)", o.updatedMs() * 1000, o.agg(), o.version());
            } else if (o.attempts() < expected) {
                under++;
            }
        }
        c6.detail = "wasted attempts " + wasted + "; " + failures + " handler failures and " + reaped
                + " reaper releases traced" + (under > 0 ? "; " + under + " rows with fewer attempts than traced "
                + "causes (a crash between the failure and its completion write)" : "")
                + (in.traceDrops > 0 ? "; WARNING trace dropped " + in.traceDrops + " entries" : "");
        c6.count("wastedAttempts", wasted).count("handlerFailures", failures).count("reaped", reaped).count("under", under);
        c6.done();
    }

    // ---------------------------------------------------------------- C7

    private void c7() {
        Check c7 = new Check("C7");
        boolean any = false;
        long max = 0;
        for (Map<String, Object> s : in.dbSamples) {
            if (s.get("retryOverdue") instanceof Number n) {
                any = true;
                if (n.longValue() > 0) {
                    if (max == 0) {
                        c7.violation(n + " rows still PENDING/PROCESSING past created_at + max-retry-duration + "
                                + "max-interval + visibility-timeout + reaper-interval", ((Number) s.get("t")).longValue() * 1000,
                                null, null);
                    }
                    max = Math.max(max, n.longValue());
                }
            }
        }
        if (!any) {
            skip("C7", "outbox.retry.max-retry-duration not set in this scenario");
            return;
        }
        c7.detail = max == 0 ? "no row outlived the retry ceiling" : "up to " + max + " rows past the ceiling";
        c7.count("maxOverdue", max);
        c7.done();
    }

    // ---------------------------------------------------------------- C8

    /**
     * No replica answering for this long is a whole-stack stall (C8). The sampler asks every replica
     * each second, so two missed rounds already leave 3s between answers; healthy runs never show 2s.
     */
    static final long STALL_MIN_MS = 4000;

    private void c8() {
        Check c8 = new Check("C8");
        if (in.nodeSamples.isEmpty()) {
            skip("C8", "no /perf/node samples");
            return;
        }
        List<long[]> unsettled = new ArrayList<>();
        long settle = (long) ((in.refreshSec + in.heartbeatTimeoutSec + 5) * 1000);
        // Start-up: sampling begins a few seconds before the load, while the replicas are still
        // agreeing on the first split, so the settle period runs from the first sample, not the load start.
        long firstSample = in.runStartMs;
        for (Map<String, Object> s : in.nodeSamples) {
            if (s.get("t") instanceof Number t) {
                firstSample = Math.min(firstSample, t.longValue());
            }
        }
        unsettled.add(new long[]{firstSample, Math.max(in.runStartMs, firstSample + settle)});
        for (Map<String, Object> f : in.faults) {
            String type = String.valueOf(f.get("type"));
            if (type.equals("kill") || type.equals("stop") || type.equals("churn") || type.equals("cut")
                    || type.equals("scale")) {
                long start = ((Number) f.get("t")).longValue();
                long end = f.get("end") instanceof Number n ? n.longValue() : start;
                unsettled.add(new long[]{start, end + settle});
            }
        }
        // A replica that joins after the start (S19's skewed one starts after the others, a scale-up
        // adds some) changes the membership just like a fault: give the rebalance the same settle time.
        Map<String, Long> firstSeen = new HashMap<>();
        for (Map<String, Object> s : in.nodeSamples) {
            if (!Boolean.TRUE.equals(s.get("down")) && s.get("t") instanceof Number t) {
                firstSeen.merge(String.valueOf(s.get("container")), t.longValue(), Math::min);
            }
        }
        for (long joined : firstSeen.values()) {
            if (joined > in.runStartMs + settle) {
                unsettled.add(new long[]{joined, joined + settle});
            }
        }
        // A replica that comes back after being down (a restart that took longer than the fault
        // window, a JVM that was slow to boot) rejoins the membership: the same rebalance again.
        // Only a down stretch longer than the heartbeat timeout counts: by then the others have
        // dropped it, so its return is a real membership change, not one missed sample.
        Map<String, Long> downSince = new HashMap<>();
        List<Map<String, Object>> byTime = new ArrayList<>(in.nodeSamples);
        byTime.sort((x, y) -> Long.compare(((Number) x.get("t")).longValue(), ((Number) y.get("t")).longValue()));
        for (Map<String, Object> s : byTime) {
            String container = String.valueOf(s.get("container"));
            long t = ((Number) s.get("t")).longValue();
            if (Boolean.TRUE.equals(s.get("down"))) {
                downSince.putIfAbsent(container, t);
            } else {
                Long since = downSince.remove(container);
                if (since != null && t - since > in.heartbeatTimeoutSec * 1000) {
                    unsettled.add(new long[]{t, t + settle});
                }
            }
        }
        // A whole-stack stall: no replica answered at all for STALL_MIN_MS or more. Every replica freezing
        // at once is the environment (S19, 13 Dec: the Mac swapped the Docker VM out for 11s), not the
        // relay, whose replicas fail one at a time. The stall and the settle after it are excused like a
        // fault, late heartbeats in them too, and the detail names the stall so it stays visible.
        List<long[]> stalls = new ArrayList<>();
        List<Long> answered = new ArrayList<>();
        for (Map<String, Object> s : in.nodeSamples) {
            if (!Boolean.TRUE.equals(s.get("down")) && s.get("t") instanceof Number t) {
                answered.add(t.longValue());
            }
        }
        answered.sort(null);
        for (int i = 1; i < answered.size(); i++) {
            long from = answered.get(i - 1);
            long to = answered.get(i);
            if (to - from >= STALL_MIN_MS) {
                stalls.add(new long[]{from, to});
                unsettled.add(new long[]{from, to + settle});
            }
        }
        TreeMap<Long, List<Map<String, Object>>> ticks = new TreeMap<>();
        for (Map<String, Object> s : in.nodeSamples) {
            long tick = ((Number) s.get("t")).longValue() / 1000;
            ticks.computeIfAbsent(tick, k -> new ArrayList<>()).add(s);
        }
        long uncoveredTicks = 0;
        long overlapTicks = 0;
        long hbLate = 0;
        long settledTicks = 0;
        Map<String, Long> emptySince = new HashMap<>();
        Map<String, Map<String, Object>> lastAnswer = new HashMap<>();
        long emptyTooLong = 0;
        for (Map.Entry<Long, List<Map<String, Object>>> tick : ticks.entrySet()) {
            long ms = tick.getKey() * 1000;
            // A tick covers [ms, ms + 999]: it is unsettled if any part of it falls in a window. Testing
            // only its start let the first tick (labelled x.000, first sample at x.291) count as settled.
            boolean settled = unsettled.stream().noneMatch(w -> ms + 999 >= w[0] && ms <= w[1]);
            int[] cover = new int[in.partitionCount];
            Map<String, Map<String, Object>> latest = new HashMap<>();
            for (Map<String, Object> s : tick.getValue()) {
                String container = String.valueOf(s.get("container"));
                if (!Boolean.TRUE.equals(s.get("down"))) {
                    latest.put(container, s);
                    lastAnswer.put(container, s);
                } else if (lastAnswer.get(container) instanceof Map<String, Object> last
                        && last.get("t") instanceof Number lt
                        && ms - lt.longValue() <= in.heartbeatTimeoutSec * 1000) {
                    // A busy replica that misses one /perf/node sample still owns its range until its
                    // heartbeat expires (S26's post-outage drain): carry its last answer forward.
                    latest.put(container, last);
                }
            }
            // A replica with no sample in this tick at all (the sampler's round straddled the second,
            // or it stalled) still owns its range until its heartbeat expires: carry it forward too.
            for (Map.Entry<String, Map<String, Object>> last : lastAnswer.entrySet()) {
                if (!latest.containsKey(last.getKey()) && last.getValue().get("t") instanceof Number lt
                        && ms - lt.longValue() <= in.heartbeatTimeoutSec * 1000
                        && tick.getValue().stream().noneMatch(x -> last.getKey().equals(String.valueOf(x.get("container"))))) {
                    latest.put(last.getKey(), last.getValue());
                }
            }
            for (Map<String, Object> s : latest.values()) {
                String container = String.valueOf(s.get("container"));
                if (s.get("partitionStart") instanceof Number a && s.get("partitionEnd") instanceof Number b) {
                    for (int p = a.intValue(); p <= b.intValue() && p < cover.length; p++) {
                        cover[p]++;
                    }
                    emptySince.remove(container);
                } else if (settled) {
                    long since = emptySince.computeIfAbsent(container, k -> ms);
                    if (ms - since > (in.refreshSec + in.heartbeatTimeoutSec) * 1000) {
                        emptyTooLong++;
                        if (emptyTooLong == 1) {
                            c8.violation("replica " + s.get("name") + " running with an empty partition range for "
                                    + (ms - since) / 1000 + "s", ms * 1000, null, null);
                        }
                    }
                }
                boolean afterStall = stalls.stream().anyMatch(w -> ms + 999 >= w[0] && ms <= w[1] + settle);
                if (!afterStall && s.get("heartbeatAgeMs") instanceof Number age
                        && age.doubleValue() > in.heartbeatTimeoutSec * 1000) {
                    hbLate++;
                    if (hbLate <= 5) {
                        c8.violation("replica " + s.get("name") + " heartbeat " + age.longValue() / 1000
                                + "s old (timeout " + (long) in.heartbeatTimeoutSec + "s)", ms * 1000, null, null);
                    }
                }
            }
            if (!settled || latest.isEmpty()) {
                continue;
            }
            settledTicks++;
            boolean gap = false;
            boolean overlap = false;
            for (int c : cover) {
                gap |= c == 0;
                overlap |= c > 1;
            }
            if (gap) {
                uncoveredTicks++;
                if (uncoveredTicks <= 5) {
                    c8.violation("partitions not covered by the live replicas in a settled period", ms * 1000, null, null);
                }
            }
            if (overlap) {
                overlapTicks++;
            }
        }
        if (overlapTicks > (in.refreshSec * 2)) {
            c8.violation("partition ranges overlapped for " + overlapTicks + "s of settled time", 0, null, null);
        }
        c8.detail = settledTicks + "s settled: " + uncoveredTicks + "s uncovered, " + overlapTicks + "s overlapping; "
                + hbLate + " late heartbeat samples";
        if (!stalls.isEmpty()) {
            long stallMs = stalls.stream().mapToLong(w -> w[1] - w[0]).sum();
            List<String> parts = new ArrayList<>();
            for (long[] w : stalls) {
                parts.add((w[1] - w[0]) / 1000 + "s from " + (w[0] - in.runStartMs) / 1000 + "s");
            }
            c8.detail += "; environment stall: no replica answered for " + String.join(", ", parts)
                    + " (excused with the settle time after it)";
            c8.count("stallSec", stallMs / 1000);
        }
        c8.count("uncoveredSec", uncoveredTicks).count("overlapSec", overlapTicks).count("lateHeartbeats", hbLate);
        c8.done();
    }

    // ---------------------------------------------------------------- C9

    private void c9() {
        Check c9 = new Check("C9");
        long deadlocks = delta(in.dbSamples, "deadlocks");
        long lockFailures = in.requests.stream().filter(RequestRecord::lockFailure).count();
        // Only the application's own errors count: nginx's 502/504 (a request routed to a replica that is
        // stopping) and transport errors (-1) say nothing about deadlocks; they are reported apart.
        long serverErrors = in.requests.stream().filter(r -> r.status() >= 500 && !r.lockFailure()
                && !gatewayError(r)).count();
        long gatewayErrors = in.requests.stream().filter(InvariantChecker::gatewayError).count();
        Map<String, Object> c1 = results.get("C1");
        Map<String, Object> c2 = results.get("C2");
        boolean clean = "PASS".equals(c1.get("status")) && "PASS".equals(c2.get("status"));
        if (deadlocks > 0 && !clean) {
            c9.violation(deadlocks + " deadlocks and C1/C2 found partial writes", 0, null, null);
        }
        if (serverErrors > 0) {
            c9.violation(serverErrors + " responses were 5xx without being a clean lock failure", 0, null, null);
        }
        c9.detail = deadlocks == 0 ? "no deadlocks (" + lockFailures + " lock-failure responses)"
                : deadlocks + " deadlocks, each a clean rollback: " + lockFailures + " 503 lock-failure responses, "
                + "no business or outbox row for them (C1, C2)";
        if (gatewayErrors > 0) {
            c9.detail += "; " + gatewayErrors + " gateway errors (502/504 from nginx, not counted)";
        }
        c9.count("deadlocks", deadlocks).count("lockFailures", lockFailures).count("serverErrors", serverErrors)
                .count("gatewayErrors", gatewayErrors);
        c9.done();
    }

    /** 502/504: nginx could not reach a replica (stopping, restarting); not an application error. */
    public static boolean gatewayError(RequestRecord r) {
        return r.status() == 502 || r.status() == 504;
    }

    // ---------------------------------------------------------------- C22

    /**
     * L9: the relay may leave an aggregate without a head for a poll or two (when the publisher held
     * the aggregate's lock), never with a wrong one; by the end of the run every deferral has been
     * retried. A missing head means the aggregate stops draining under claim-strategy=head-marker; a
     * misplaced one means a later version could be claimed first.
     */
    private void c22() {
        if (!in.db.headColumn) {
            skip("C22", "outbox_event has no is_head column (outbox library before the head marker)");
            return;
        }
        Check c22 = new Check("C22");
        for (Object[] b : in.db.brokenHeads) {
            long marked = (Long) b[2];
            String what = marked == 0 ? "no head among " + b[1] + " unfinished events"
                    : marked > 1 ? marked + " heads among " + b[1] + " unfinished events"
                    : "head on v" + b[4] + ", lowest unfinished is v" + b[3];
            c22.violation(what, 0, (String) b[0], (Long) b[3]);
        }
        long unfinishedAggregates = in.db.oe.stream().filter(o -> o.status().equals("PENDING")
                || o.status().equals("PROCESSING")).map(DbSnapshot.Oe::agg).distinct().count();
        c22.detail = c22.violations == 0
                ? unfinishedAggregates + " aggregate(s) with unfinished events at the end, each with its lowest version marked"
                : c22.violations + " of " + unfinishedAggregates + " aggregate(s) with unfinished events have a missing or wrong head";
        c22.count("unfinishedAggregates", unfinishedAggregates).count("brokenHeads", c22.violations);
        c22.done();
    }

    // ---------------------------------------------------------------- C12, C15, C19, C21 (audit)

    private void auditChecks() {
        for (String id : List.of("C12", "C15", "C19", "C21")) {
            String why = unsupported(in.adapter, id);
            if (why != null) {
                skip(id, why);
            } else if (audit == null) {
                skip(id, in.adapter.audit().isEmpty() ? in.adapter.name() + " has no audit trail"
                        : "audit trigger off in this scenario (audit: false)");
            } else {
                results.put(id, switch (id) {
                    case "C12" -> audit.c12();
                    case "C15" -> audit.c15();
                    case "C19" -> audit.c19();
                    default -> audit.c21();
                });
            }
        }
    }

    /** The audit analysis of this run (null without the trigger), for the report's panels. */
    public AuditChecks audit() {
        return audit;
    }

    // ---------------------------------------------------------------- C10

    private void c10() {
        Check c10 = new Check("C10");
        long maxOverdue = 0;
        long maxRows = 0;
        long maxLive = 0;
        for (Map<String, Object> s : in.dbSamples) {
            if (s.get("overduePrune") instanceof Number n) {
                maxOverdue = Math.max(maxOverdue, n.longValue());
            }
            if (s.get("relayInstances") instanceof Number n) {
                maxRows = Math.max(maxRows, n.longValue());
            }
            if (s.get("liveInstances") instanceof Number n) {
                maxLive = Math.max(maxLive, n.longValue());
            }
        }
        if (maxOverdue > 0) {
            c10.violation("relay_instance kept " + maxOverdue + " rows whose heartbeat is older than the prune "
                    + "threshold (10x timeout + refresh)", 0, null, null);
        }
        Set<String> present = new HashSet<>();
        for (DbSnapshot.Oe o : in.db.oe) {
            present.add(o.id().toString());
        }
        long notDeleted = 0;
        for (Map<String, Object> row : in.agedRows) {
            if (present.contains(String.valueOf(row.get("id")))) {
                notDeleted++;
                if (notDeleted <= 20) {
                    c10.violation(row.get("status") + " row " + row.get("id") + " is 400 days old and was not cleaned up",
                            0, null, null);
                }
            }
        }
        if (!in.agedRows.isEmpty() && !in.cleanupEnabled) {
            c10.note("cleanup is disabled, so aged rows are expected to stay");
        }
        c10.detail = "relay_instance at most " + maxRows + " rows (" + maxLive + " live); aged rows "
                + in.agedRows.size() + ", not deleted " + notDeleted;
        c10.count("maxRelayInstanceRows", maxRows).count("agedNotDeleted", notDeleted);
        c10.done();
    }

    // ---------------------------------------------------------------- C11

    private void c11() {
        Check c11 = new Check("C11");
        Map<UUID, Map<Long, DbSnapshot.Re>> firstArrival = new HashMap<>();
        for (DbSnapshot.Re r : in.db.re) {
            firstArrival.computeIfAbsent(r.account(), k -> new HashMap<>()).putIfAbsent(r.version(), r);
        }
        long accounts = 0;
        long contentMismatches = 0;
        for (Map.Entry<UUID, Long> account : in.db.balances.entrySet()) {
            accounts++;
            String agg = account.getKey().toString();
            Map<Long, DbSnapshot.Tx> bySeq = txBySeq.getOrDefault(account.getKey(), Map.of());
            long last = bySeq.keySet().stream().mapToLong(Long::longValue).max().orElse(0);
            Map<Long, DbSnapshot.Re> arrivals = firstArrival.getOrDefault(account.getKey(), Map.of());
            long running = in.openingBalance;
            boolean reported = false;
            for (long v = 1; v <= last; v++) {
                DbSnapshot.Tx t = bySeq.get(v);
                DbSnapshot.Re r = arrivals.get(v);
                if (r != null) {
                    running += signed(r.type(), r.amount());
                    if (!"NOOP".equals(r.type()) && r.resulting() != running) {
                        contentMismatches++;
                        if (!reported) {
                            c11.violation("v" + v + " says balance " + r.resulting() + ", replay gives " + running,
                                    r.receivedMs() * 1000, agg, v);
                            reported = true;
                        }
                        running = r.resulting();
                    }
                } else if (t != null && oeByBtx.containsKey(t.id())) {
                    running += signed(t.type(), t.amount()); // FAILED (or stuck: C1) event: take the ledger's record
                }
            }
            if (running != account.getValue()) {
                c11.violation("final balance " + account.getValue() + " but replaying the events gives " + running,
                        0, agg, null);
            }
        }
        c11.detail = accounts + " accounts replayed in account_seq order from the consumer's records";
        c11.count("accounts", accounts).count("contentMismatches", contentMismatches);
        c11.done();
    }

    private static long signed(String type, long amount) {
        return switch (type) {
            case "DEPOSIT", "TRANSFER_IN" -> amount;
            case "WITHDRAW", "TRANSFER_OUT" -> -amount;
            default -> 0;
        };
    }

    static long delta(List<Map<String, Object>> samples, String key) {
        Long first = null;
        long last = 0;
        for (Map<String, Object> s : samples) {
            if (s.get(key) instanceof Number n) {
                if (first == null) {
                    first = n.longValue();
                }
                last = n.longValue();
            }
        }
        return first == null ? 0 : last - first;
    }

    private void skip(String id, String why) {
        Map<String, Object> r = new LinkedHashMap<>();
        r.put("id", id);
        r.put("name", NAMES.get(id));
        r.put("status", Verdict.SKIP.name());
        r.put("detail", why);
        r.put("violations", 0);
        r.put("offenders", List.of());
        results.put(id, r);
    }

    /** Collects violations for one invariant; keeps the first 20 as offenders. */
    private final class Check {
        final String id;
        long violations;
        String detail = "";
        final List<Map<String, Object>> offenders = new ArrayList<>();
        final Map<String, Object> counts = new LinkedHashMap<>();
        final List<String> notes = new ArrayList<>();

        Check(String id) {
            this.id = id;
        }

        void violation(String message, long tUs, String agg, Long version) {
            violations++;
            if (offenders.size() < 20) {
                Map<String, Object> o = new LinkedHashMap<>();
                o.put("msg", message);
                if (tUs > 0) {
                    o.put("t", tUs);
                }
                if (agg != null) {
                    o.put("agg", agg);
                }
                if (version != null) {
                    o.put("v", version);
                }
                offenders.add(o);
            }
        }

        Check count(String key, long value) {
            counts.put(key, value);
            return this;
        }

        void note(String note) {
            notes.add(note);
        }

        void done() {
            Map<String, Object> r = new LinkedHashMap<>();
            r.put("id", id);
            r.put("name", NAMES.get(id));
            r.put("status", (violations == 0 ? Verdict.PASS : Verdict.FAIL).name());
            r.put("violations", violations);
            r.put("detail", detail);
            r.put("counts", counts);
            if (!notes.isEmpty()) {
                r.put("note", String.join("; ", notes));
            }
            r.put("offenders", offenders);
            results.put(id, r);
        }
    }
}
