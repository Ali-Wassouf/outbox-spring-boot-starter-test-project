package space.aliwassouf.ledgerdemo.perf.analysis;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

/**
 * The audit-based invariants (follow-up plan, section 3), from the H1 trail alone, all on the
 * database's clock:
 * <ul>
 *   <li>C12 exclusive claims: a claim is entitled to its row until it completes, or, if a reaper
 *       releases it, until its last stamp plus the visibility timeout. A new claim inside that
 *       entitlement (a premature reap followed by a re-claim) or a claim that changes owner without
 *       leaving PROCESSING is an overlap.</li>
 *   <li>C15 backoff respected: the claim that starts attempt n+1 comes at or after the
 *       next_retry_at written when attempt n failed, and at least the configured backoff after
 *       that failure was recorded.</li>
 *   <li>C19 graceful release time: rows a gracefully stopped (or scaled-down) replica held are
 *       PENDING or terminal within shutdown grace + poll interval + margin (fault log).</li>
 *   <li>C21 no premature reaping: every reaper release happens at a claim age of at least the
 *       visibility timeout.</li>
 * </ul>
 *
 * <p>Transitions out of PROCESSING are classified from the row's own history: PUBLISHED; PENDING
 * with attempts unchanged = graceful release (L10); PENDING with attempts + 1 and a next_retry_at =
 * retry after a failure; PENDING with attempts + 1 and no next_retry_at = reaper release; FAILED in a
 * transaction that also holds a reaper release, or that dead-letters several rows (the reaper's
 * bulk UPDATE) = reaper dead-letter, otherwise a handler dead-letter. FAILED back to PENDING is a
 * requeue (L11).
 */
public final class AuditChecks {

    public static final class Params {
        public double visibilitySec = 300;
        public double toleranceSec = 1.0;
        /** Backoff shape (outbox.retry.*); retryInitialSec <= 0 skips the delay part of C15. */
        public double retryInitialSec = 1;
        public double retryMultiplier = 2;
        public double retryMaxSec = 300;
        /** C19 bound: shutdown grace period + poll interval + margin. */
        public double releaseBoundSec = 9;
        /** Postgres clock minus the clock the fault log was written with, ms. */
        public long dbMinusHostMs;
        /** Fault log: "stop" entries with "instance", "scale" entries with "removed": [{instance, ...}]. */
        public List<Map<String, Object>> faults = List.of();
    }

    /** One claim of one event, database time (µs). endUs 0 = still PROCESSING when the audit was read. */
    public record Claim(UUID eventId, String agg, long version, String owner, long startUs, long lastStampUs,
            long endUs, String end) {
    }

    private record Retry(long markUs, long nextRetryAtUs, int attempts) {
    }

    private final Params p;
    private final long tolUs;
    private final long visUs;
    public final List<Claim> claims = new ArrayList<>();
    /** Events that went FAILED → PENDING (requeued). */
    public final Set<UUID> requeued = new HashSet<>();
    /** Database time (µs) of each event's last failure (retry, dead-letter or reaper release). */
    public final Map<UUID, Long> lastFailureUs = new HashMap<>();

    private final Result c12 = new Result("C12");
    private final Result c15 = new Result("C15");
    private final Result c21 = new Result("C21");
    private long overlaps;
    private long steals;
    private long retriesChecked;
    private long earlyRetries;
    private long reaperReleases;
    private long premature;
    private double minReapAgeSec = Double.NaN;
    /** For the report's clock panel: every reap and early claim, as [host epoch ms, seconds]. Capped. */
    private static final int MAX_POINTS = 5000;
    private final List<double[]> reapPoints = new ArrayList<>();
    private final List<double[]> overlapPoints = new ArrayList<>();
    private final List<double[]> earlyRetryPoints = new ArrayList<>();

    private static void point(List<double[]> to, long hostUs, double sec) {
        if (to.size() < MAX_POINTS) {
            to.add(new double[]{hostUs / 1000, Math.round(sec * 1000) / 1000.0});
        }
    }

    public AuditChecks(List<DbSnapshot.Audit> audit, Params params) {
        this.p = params;
        this.tolUs = (long) (params.toleranceSec * 1e6);
        this.visUs = (long) (params.visibilitySec * 1e6);
        Map<UUID, List<DbSnapshot.Audit>> byEvent = new LinkedHashMap<>();
        for (DbSnapshot.Audit a : audit) {
            byEvent.computeIfAbsent(a.eventId(), k -> new ArrayList<>()).add(a);
        }
        Set<Long> reaperTx = reaperTransactions(byEvent);
        for (List<DbSnapshot.Audit> rows : byEvent.values()) {
            rows.sort((a, b) -> Long.compare(a.auditId(), b.auditId()));
            walk(rows, reaperTx);
        }
    }

    private static Set<Long> reaperTransactions(Map<UUID, List<DbSnapshot.Audit>> byEvent) {
        Set<Long> reaper = new HashSet<>();
        Map<Long, Integer> deadLetters = new HashMap<>();
        for (List<DbSnapshot.Audit> rows : byEvent.values()) {
            DbSnapshot.Audit prev = null;
            for (DbSnapshot.Audit a : rows) {
                if (prev != null && "PROCESSING".equals(prev.newStatus()) && a.attempts() > prev.attempts()) {
                    if ("PENDING".equals(a.newStatus()) && a.nextRetryAtUs() == 0) {
                        reaper.add(a.txid());
                    } else if ("FAILED".equals(a.newStatus())) {
                        deadLetters.merge(a.txid(), 1, Integer::sum);
                    }
                }
                prev = a;
            }
        }
        deadLetters.forEach((tx, n) -> {
            if (n >= 2) {
                reaper.add(tx);
            }
        });
        return reaper;
    }

    private void walk(List<DbSnapshot.Audit> rows, Set<Long> reaperTx) {
        String status = null;
        int attempts = 0;
        long prevStampUs = 0;
        String owner = null;
        long startUs = 0;
        long lastStampUs = 0;
        boolean open = false;
        long entitledUntilUs = Long.MIN_VALUE;
        String prevOwner = null;
        Retry retry = null;
        DbSnapshot.Audit first = rows.get(0);
        UUID id = first.eventId();
        for (DbSnapshot.Audit a : rows) {
            String next = a.op() == 'D' ? null : a.newStatus();
            boolean wasProcessing = "PROCESSING".equals(status);
            if ("PROCESSING".equals(next)) {
                if (!wasProcessing) {
                    if (entitledUntilUs != Long.MIN_VALUE && a.dbTimeUs() < entitledUntilUs - tolUs) {
                        overlaps++;
                        point(overlapPoints, host(a.dbTimeUs()), (entitledUntilUs - a.dbTimeUs()) / 1e6);
                        c12.violation("claimed by " + a.lockedBy() + " " + sec(entitledUntilUs - a.dbTimeUs())
                                + "s before the previous claim (" + prevOwner + ") expired: the reaper released it early",
                                host(a.dbTimeUs()), a.agg(), a.version());
                    }
                    if (retry != null) {
                        checkBackoff(retry, a);
                    }
                    retry = null;
                    owner = a.lockedBy();
                    startUs = a.dbTimeUs();
                    lastStampUs = a.dbTimeUs();
                    open = true;
                } else if (!Objects.equals(a.lockedBy(), owner)) {
                    steals++;
                    c12.violation("claim moved from " + owner + " to " + a.lockedBy() + " without leaving PROCESSING",
                            host(a.dbTimeUs()), a.agg(), a.version());
                    claims.add(new Claim(id, a.agg(), a.version(), owner, startUs, lastStampUs, a.dbTimeUs(), "stolen"));
                    owner = a.lockedBy();
                    startUs = a.dbTimeUs();
                    lastStampUs = a.dbTimeUs();
                } else if (a.processingStartedAtUs() != prevStampUs) {
                    lastStampUs = a.dbTimeUs(); // renewal before a handler run (L2)
                }
            } else if (wasProcessing && open) {
                int delta = a.attempts() - attempts;
                String kind;
                if (next == null) {
                    kind = "deleted";
                } else if ("PUBLISHED".equals(next)) {
                    kind = "published";
                } else if ("PENDING".equals(next) && delta <= 0) {
                    kind = "released";
                } else if ("PENDING".equals(next) && a.nextRetryAtUs() != 0) {
                    kind = "retry";
                } else if ("PENDING".equals(next)) {
                    kind = "reaped";
                } else if ("FAILED".equals(next) && reaperTx.contains(a.txid())) {
                    kind = "reaped-failed";
                } else if ("FAILED".equals(next)) {
                    kind = "failed";
                } else {
                    kind = next.toLowerCase();
                }
                long end = a.dbTimeUs();
                long entitled = end;
                if (kind.startsWith("reaped")) {
                    reaperReleases++;
                    long age = end - lastStampUs;
                    double ageSec = age / 1e6;
                    minReapAgeSec = Double.isNaN(minReapAgeSec) ? ageSec : Math.min(minReapAgeSec, ageSec);
                    point(reapPoints, host(end), ageSec);
                    if (age < visUs - tolUs) {
                        premature++;
                        c21.violation("reaped at claim age " + sec(age) + "s (database time), visibility timeout "
                                + sec(visUs) + "s; claimed by " + owner, host(end), a.agg(), a.version());
                    }
                    entitled = Math.max(end, lastStampUs + visUs);
                }
                if (kind.equals("retry")) {
                    retry = new Retry(end, a.nextRetryAtUs(), a.attempts());
                }
                if (kind.equals("retry") || kind.startsWith("reaped") || kind.equals("failed")) {
                    lastFailureUs.put(id, end);
                }
                claims.add(new Claim(id, a.agg(), a.version(), owner, startUs, lastStampUs, end, kind));
                entitledUntilUs = entitled;
                prevOwner = owner;
                open = false;
            } else if ("FAILED".equals(status) && "PENDING".equals(next)) {
                requeued.add(id);
                retry = null;
            }
            status = next;
            attempts = a.attempts();
            prevStampUs = a.processingStartedAtUs();
        }
        if (open) {
            DbSnapshot.Audit last = rows.get(rows.size() - 1);
            claims.add(new Claim(id, last.agg(), last.version(), owner, startUs, lastStampUs, 0, "open"));
        }
    }

    private void checkBackoff(Retry retry, DbSnapshot.Audit claim) {
        retriesChecked++;
        long t = claim.dbTimeUs();
        if (retry.nextRetryAtUs() > 0 && t < retry.nextRetryAtUs() - tolUs) {
            earlyRetries++;
            point(earlyRetryPoints, host(t), (retry.nextRetryAtUs() - t) / 1e6);
            c15.violation("attempt " + (retry.attempts() + 1) + " claimed " + sec(retry.nextRetryAtUs() - t)
                    + "s before its next_retry_at", host(t), claim.agg(), claim.version());
            return;
        }
        if (p.retryInitialSec > 0) {
            double expected = Math.min(p.retryMaxSec,
                    p.retryInitialSec * Math.pow(p.retryMultiplier, Math.max(0, retry.attempts() - 1)));
            double waited = (t - retry.markUs()) / 1e6;
            if (waited < expected - p.toleranceSec) {
                earlyRetries++;
                point(earlyRetryPoints, host(t), expected - waited);
                c15.violation("attempt " + (retry.attempts() + 1) + " claimed " + fmt(waited) + "s after attempt "
                        + retry.attempts() + " failed; the backoff is " + fmt(expected) + "s", host(t), claim.agg(),
                        claim.version());
            }
        }
    }

    public Map<String, Object> c12() {
        c12.detail = claims.size() + " claims: " + overlaps + " started inside the previous claim's entitlement, "
                + steals + " changed owner without a release";
        Map<String, Object> r = c12.count("claims", claims.size()).count("overlaps", overlaps).count("steals", steals).done();
        r.put("points", overlapPoints);   // [t ms, how many seconds before the previous claim expired]
        return r;
    }

    public Map<String, Object> c15() {
        c15.detail = retriesChecked == 0 ? "no retried event in this run" : retriesChecked
                + " retries checked against next_retry_at and the backoff, " + earlyRetries + " early";
        Map<String, Object> r = c15.count("retries", retriesChecked).count("early", earlyRetries).done();
        r.put("points", earlyRetryPoints);   // [t ms, how many seconds too early]
        return r;
    }

    public Map<String, Object> c21() {
        c21.detail = reaperReleases == 0 ? "no reaper release in this run" : reaperReleases + " reaper releases, "
                + premature + " below the visibility timeout (" + fmt(p.visibilitySec) + "s); youngest at "
                + fmt(minReapAgeSec) + "s";
        c21.count("reaperReleases", reaperReleases).count("premature", premature);
        Map<String, Object> r = c21.done();
        r.put("points", reapPoints);   // [t ms, claim age in seconds when the reaper released it]
        r.put("visibilitySec", p.visibilitySec);
        if (!Double.isNaN(minReapAgeSec)) {
            ((Map<String, Object>) r.get("counts")).put("minClaimAgeSec", Math.round(minReapAgeSec * 1000) / 1000.0);
        }
        return r;
    }

    /** C19 from the fault log: every graceful stop and scale-down. */
    @SuppressWarnings("unchecked")
    public Map<String, Object> c19() {
        List<Map<String, Object>> stops = new ArrayList<>();
        for (Map<String, Object> f : p.faults) {
            String type = String.valueOf(f.get("type"));
            if (type.equals("stop") && f.get("t") instanceof Number t) {
                stops.add(stopEntry(t.longValue(), String.valueOf(f.get("target")), f.get("instance")));
            } else if (type.equals("scale") && f.get("removed") instanceof List<?> removed && f.get("t") instanceof Number t) {
                for (Object o : removed) {
                    Map<String, Object> m = (Map<String, Object>) o;
                    long at = m.get("t") instanceof Number own ? own.longValue() : t.longValue();
                    stops.add(stopEntry(at, String.valueOf(m.get("name")), m.get("instance")));
                }
            }
        }
        if (stops.isEmpty()) {
            return skip("C19", "no graceful stop or scale-down in this run");
        }
        Map<String, List<Claim>> byOwner = new HashMap<>();
        for (Claim c : claims) {
            if (c.owner() != null) {
                byOwner.computeIfAbsent(c.owner(), k -> new ArrayList<>()).add(c);
            }
        }
        Result r = new Result("C19");
        long boundUs = (long) (p.releaseBoundSec * 1e6);
        long held = 0;
        long late = 0;
        long unknown = 0;
        double worst = 0;
        for (Map<String, Object> s : stops) {
            Object instance = s.get("instance");
            if (instance == null || "null".equals(String.valueOf(instance))) {
                unknown++;
                s.put("note", "instance id unknown");
                continue;
            }
            long stopUs = (((Number) s.get("t")).longValue() + p.dbMinusHostMs) * 1000;
            int n = 0;
            double max = 0;
            Map<String, Integer> kinds = new LinkedHashMap<>();
            for (Claim c : byOwner.getOrDefault(String.valueOf(instance), List.of())) {
                if (c.startUs() > stopUs + boundUs || (c.endUs() != 0 && c.endUs() <= stopUs)) {
                    continue;
                }
                n++;
                kinds.merge(c.end(), 1, Integer::sum);
                if (c.endUs() == 0) {
                    late++;
                    r.violation(s.get("target") + " stopped; v" + c.version() + " still PROCESSING at the end of the run",
                            host(stopUs), c.agg(), c.version());
                    max = Double.POSITIVE_INFINITY;
                    continue;
                }
                double rel = (c.endUs() - stopUs) / 1e6;
                // A row the stopping replica finished itself (published, or a recorded outcome) was
                // never stuck: only hand-backs and reaper releases are judged against the bound.
                boolean finishedByOwner = "published".equals(c.end()) || "failed".equals(c.end()) || "retry".equals(c.end());
                if (finishedByOwner) {
                    continue;
                }
                max = Math.max(max, rel);
                if (c.endUs() - stopUs > boundUs) {
                    late++;
                    r.violation(s.get("target") + " stopped; v" + c.version() + " held until " + fmt(rel) + "s later ("
                            + c.end() + "), bound " + fmt(p.releaseBoundSec) + "s", host(c.endUs()), c.agg(), c.version());
                }
            }
            held += n;
            worst = Math.max(worst, max);
            s.put("held", n);
            s.put("maxReleaseSec", Double.isInfinite(max) ? null : Math.round(max * 1000) / 1000.0);
            s.put("ends", kinds);
        }
        r.detail = stops.size() + " graceful stops: " + held + " held rows, " + late + " not released within "
                + fmt(p.releaseBoundSec) + "s (shutdown start and HTTP drain + grace + poll + margin)" + (unknown > 0 ? "; " + unknown
                + " stops with an unknown instance id" : "") + "; slowest hand-back "
                + (Double.isInfinite(worst) ? "never" : fmt(worst) + "s");
        r.count("stops", stops.size()).count("heldRows", held).count("late", late);
        Map<String, Object> out = r.done();
        out.put("boundSec", p.releaseBoundSec);
        out.put("stops", stops);
        return out;
    }

    private static Map<String, Object> stopEntry(long tMs, String target, Object instance) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("t", tMs);
        m.put("target", target);
        m.put("instance", instance);
        return m;
    }

    /** Whether the event's last failure (database time) falls inside one of the host-time windows. */
    public boolean failedDuring(UUID id, List<long[]> hostWindowsMs) {
        Long t = lastFailureUs.get(id);
        if (t == null) {
            return false;
        }
        long hostMs = t / 1000 - p.dbMinusHostMs;
        for (long[] w : hostWindowsMs) {
            if (hostMs >= w[0] && hostMs <= w[1]) {
                return true;
            }
        }
        return false;
    }

    private long host(long dbUs) {
        return dbUs - p.dbMinusHostMs * 1000;
    }

    private static String sec(long us) {
        return fmt(us / 1e6);
    }

    private static String fmt(double v) {
        return String.valueOf(Math.round(v * 100) / 100.0);
    }

    public static Map<String, Object> skip(String id, String why) {
        Map<String, Object> r = new LinkedHashMap<>();
        r.put("id", id);
        r.put("name", InvariantChecker.NAMES.get(id));
        r.put("status", Verdict.SKIP.name());
        r.put("detail", why);
        r.put("violations", 0);
        r.put("offenders", List.of());
        return r;
    }

    /** Result in the runner's format {id, name, status, violations, detail, counts, offenders}. */
    static final class Result {
        final String id;
        long violations;
        String detail = "";
        final List<Map<String, Object>> offenders = new ArrayList<>();
        final Map<String, Object> counts = new LinkedHashMap<>();

        Result(String id) {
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

        Result count(String key, long value) {
            counts.put(key, value);
            return this;
        }

        Map<String, Object> done() {
            Map<String, Object> r = new LinkedHashMap<>();
            r.put("id", id);
            r.put("name", InvariantChecker.NAMES.get(id));
            r.put("status", (violations == 0 ? Verdict.PASS : Verdict.FAIL).name());
            r.put("violations", violations);
            r.put("detail", detail);
            r.put("counts", counts);
            r.put("offenders", offenders);
            return r;
        }
    }
}
