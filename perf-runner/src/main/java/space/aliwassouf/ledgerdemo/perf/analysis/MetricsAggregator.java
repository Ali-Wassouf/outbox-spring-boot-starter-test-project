package space.aliwassouf.ledgerdemo.perf.analysis;

import org.HdrHistogram.Histogram;
import space.aliwassouf.ledgerdemo.perf.load.RequestRecord;
import space.aliwassouf.ledgerdemo.perf.scenario.Scenario;
import space.aliwassouf.ledgerdemo.perf.util.Stats;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;

/**
 * Turns one run's raw records into the numbers of section 7.3: end-to-end and stage latencies
 * (HdrHistogram, from the intended request time), throughput over time, backlog, efficiency, and
 * per-stage utilization, from which it names the bottleneck. Also measures the inputs of the
 * throughput model (7.1) so model expectations can be evaluated with real values.
 */
public final class MetricsAggregator {

    public static final class Input {
        public Scenario scenario;
        public List<RequestRecord> requests = List.of();
        public DbSnapshot db;
        public List<Map<String, Object>> trace = List.of();
        public List<Map<String, Object>> dbSamples = List.of();
        public List<Map<String, Object>> kafkaSamples = List.of();
        public List<Map<String, Object>> nodeSamples = List.of();
        public List<Map<String, Object>> promSamples = List.of();
        public List<Map<String, Object>> dockerSamples = List.of();
        public List<Map<String, Object>> hostSamples = List.of();
        public Map<String, Map<String, Object>> limits = Map.of();
        public long windowStartMs;
        public long windowEndMs;
        public long drainEndMs;
        public double warmupSec;
        public int replicas;
        public int batchSize = 50;
        public double pollIntervalSec = 1;
        /** Container clock to host clock, microseconds (from the CLOCK lines). */
        public long containerToHostUs;
        public UUID hotAccount;
        public int vmCpus = 1;
        public long preloadRows;
        /** MAX_CLAIMS_PER_AGGREGATE: the longest run one claim takes per aggregate (S23's drain cap). */
        public int maxClaimsPerAggregate = 10;
        /** outbox.relay.max-batches-per-poll: full batches back to back before one poll-interval sleep. */
        public int maxBatchesPerPoll = 10;
    }

    private final Input in;
    private final Map<String, Object> metrics = new LinkedHashMap<>();
    private final Map<String, Object> out = new LinkedHashMap<>();

    /** The application's Hikari pool in the Prometheus samples. */
    static final String APP_POOL = "hikaricp_connections";
    /** The outbox library's own pool "outbox", kept apart by {@code Samplers.addPromLine}. */
    static final String OUTBOX_POOL = "outbox_pool";

    /**
     * One connection pool per ledger-service replica, from the Prometheus samples
     * ({@code <prefix>_pending}, {@code _active}, {@code _max}). Prometheus, not /perf/node,
     * because the scrape needs no application connection: /perf/node queries the database on the
     * application's pool, so while that pool is exhausted it misses its timeout, and the pool chart
     * had gaps exactly when the pool mattered. The consumer's scrape is left out.
     *
     * @param prefix {@link #APP_POOL} or {@link #OUTBOX_POOL}
     * @return {@code series}: replica name to [t s, waiting, active, max]; {@code summary}: replica
     *         name to its waiting share and peaks; {@code worstWaitingShare}. The outbox pool is empty
     *         when the library has no pool of its own (shared mode, or a version before 1.1).
     */
    static Map<String, Object> pool(List<Map<String, Object>> promSamples, List<Map<String, Object>> nodeSamples,
            long windowStartMs, String prefix) {
        Map<String, String> names = new HashMap<>();
        for (Map<String, Object> n : nodeSamples) {
            if (n.get("container") != null && n.get("name") != null) {
                names.put(String.valueOf(n.get("container")), String.valueOf(n.get("name")));
            }
        }
        Map<String, List<double[]>> series = new LinkedHashMap<>();
        for (Map<String, Object> s : promSamples) {
            String container = String.valueOf(s.get("container"));
            if (container.equals("consumer") || !(s.get(prefix + "_pending") instanceof Number waiting)) {
                continue;
            }
            double t = (((Number) s.get("t")).longValue() - windowStartMs) / 1000.0;
            series.computeIfAbsent(names.getOrDefault(container, container), k -> new ArrayList<>()).add(new double[]{t,
                    waiting.doubleValue(),
                    s.get(prefix + "_active") instanceof Number a ? a.doubleValue() : 0,
                    s.get(prefix + "_max") instanceof Number m ? m.doubleValue() : 0});
        }
        Map<String, Object> summary = new LinkedHashMap<>();
        double worst = 0;
        for (Map.Entry<String, List<double[]>> e : series.entrySet()) {
            int waitingSamples = 0;
            double maxWaiting = 0;
            double maxActive = 0;
            double size = 0;
            for (double[] p : e.getValue()) {
                if (p[1] > 0) {
                    waitingSamples++;
                }
                maxWaiting = Math.max(maxWaiting, p[1]);
                maxActive = Math.max(maxActive, p[2]);
                size = Math.max(size, p[3]);
            }
            double share = (double) waitingSamples / e.getValue().size();
            worst = Math.max(worst, share);
            summary.put(e.getKey(), Map.of("waitingShare", Stats.round(share, 3), "maxWaiting", maxWaiting,
                    "maxActive", maxActive, "size", size));
        }
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("series", series);
        out.put("summary", summary);
        out.put("worstWaitingShare", worst);
        return out;
    }

    public MetricsAggregator(Input input) {
        this.in = input;
    }

    public Map<String, Object> compute() {
        long measureFromUs = (in.windowStartMs + (long) (in.warmupSec * 1000)) * 1000;
        Map<UUID, Long> firstArrivalUs = new HashMap<>();
        long duplicates = 0;
        for (DbSnapshot.Re r : in.db.re) {
            if (r.btx() != null) {
                firstArrivalUs.putIfAbsent(r.btx(), r.receivedMs() * 1000 + in.containerToHostUs);
            }
            if ("DUPLICATE".equals(r.outcome())) {
                duplicates++;
            }
        }

        requests(measureFromUs);
        latencies(measureFromUs, firstArrivalUs);
        throughput(firstArrivalUs);
        stagesAndModel();
        backlog();
        claimQuery();
        utilization();
        metrics.put("duplicates", duplicates);
        metrics.put("deliveries", in.db.re.size());
        metrics.put("outbox_rows", in.db.oe.size());
        metrics.put("failed_rows", in.db.oe.stream().filter(o -> "FAILED".equals(o.status())).count());
        long skipped = in.trace.stream().filter(e -> "MARK_SKIPPED".equals(e.get("ph"))).count();
        long reaped = in.trace.stream().filter(e -> "REAPED".equals(e.get("ph"))).count();
        metrics.put("mark_skipped", skipped);
        metrics.put("reaped", reaped);
        out.put("metrics", metrics);
        return out;
    }

    // ------------------------------------------------------------- requests

    private void requests(long measureFromUs) {
        long ok = 0;
        long conflicts = 0;
        long lock = 0;
        long errors = 0;
        long server = 0;
        long gateway = 0;
        Histogram lag = Stats.histogram();
        for (RequestRecord r : in.requests) {
            if (r.ok()) {
                ok++;
            } else if (r.status() == 409) {
                conflicts++;
            } else if (r.lockFailure()) {
                lock++;
            } else if (r.status() < 0) {
                errors++;
            } else if (InvariantChecker.gatewayError(r)) {
                gateway++;
            } else if (r.status() >= 500) {
                server++;
            }
            Stats.record(lag, r.startUs() - r.intendedUs());
        }
        double windowSec = Math.max(1, (in.windowEndMs - in.windowStartMs) / 1000.0);
        metrics.put("requests_total", in.requests.size());
        metrics.put("requests_ok", ok);
        metrics.put("requests_409", conflicts);
        metrics.put("requests_lock_failures", lock);
        metrics.put("requests_unknown_outcome", errors);
        metrics.put("requests_5xx", server);
        metrics.put("requests_gateway_errors", gateway);
        metrics.put("request_rate", Stats.round(in.requests.size() / windowSec, 2));
        metrics.put("schedule_lag_p99_ms", lag.getTotalCount() == 0 ? 0 : lag.getValueAtPercentile(99) / 1000.0);
        metrics.put("schedule_lag_max_ms", lag.getMaxValue() / 1000.0);
    }

    // ------------------------------------------------------------- latency

    private void latencies(long measureFromUs, Map<UUID, Long> firstArrivalUs) {
        Histogram http = Stats.histogram();
        Histogram e2e = Stats.histogram();
        Histogram outboxDelay = Stats.histogram();
        Histogram firstStep = Stats.histogram();
        TreeMap<Long, Histogram> windows = new TreeMap<>();
        double firstStepSec = "steps".equals(in.scenario.load.shape) && !in.scenario.load.steps.isEmpty()
                ? in.scenario.load.steps.get(0).seconds : Double.MAX_VALUE;
        long firstStepEndUs = in.windowStartMs * 1000 + (long) (firstStepSec * 1e6);
        long firstStepFromUs = in.windowStartMs * 1000 + (long) (Math.min(in.warmupSec, firstStepSec / 3) * 1e6);
        long undelivered = 0;
        String hot = in.hotAccount == null ? null : in.hotAccount.toString();
        for (RequestRecord r : in.requests) {
            boolean measured = r.intendedUs() >= measureFromUs;
            if (measured) {
                Stats.record(http, r.endUs() - r.intendedUs());
            }
            if (!r.ok() || r.txIds().length == 0) {
                continue;
            }
            long arrival = 0;
            boolean all = true;
            for (String id : r.txIds()) {
                Long a = firstArrivalUs.get(UUID.fromString(id));
                if (a == null) {
                    all = false;
                    break;
                }
                arrival = Math.max(arrival, a);
            }
            if (!all) {
                undelivered++;
                continue;
            }
            long latency = arrival - r.intendedUs();
            if (r.intendedUs() >= firstStepFromUs && r.intendedUs() < firstStepEndUs) {
                Stats.record(firstStep, latency);
            }
            if (!measured) {
                continue;
            }
            Stats.record(e2e, latency);
            Stats.record(outboxDelay, arrival - r.endUs());
            long window = (r.intendedUs() / 1000 - in.windowStartMs) / 10_000;
            windows.computeIfAbsent(window, k -> Stats.histogram()).recordValue(Math.max(0, Math.min(latency,
                    3_600_000_000L)));
        }
        Map<String, Object> latency = new LinkedHashMap<>();
        latency.put("http", Stats.percentilesMs(http));
        latency.put("e2e", Stats.percentilesMs(e2e));
        latency.put("outboxDelay", Stats.percentilesMs(outboxDelay));
        latency.put("e2eCurve", Stats.curveMs(e2e));
        List<double[]> perWindow = new ArrayList<>();
        for (Map.Entry<Long, Histogram> w : windows.entrySet()) {
            Histogram h = w.getValue();
            perWindow.add(new double[]{w.getKey() * 10, h.getValueAtPercentile(50) / 1000.0,
                    h.getValueAtPercentile(90) / 1000.0, h.getValueAtPercentile(99) / 1000.0, h.getMaxValue() / 1000.0});
        }
        latency.put("e2eWindows", perWindow);
        out.put("latency", latency);
        metrics.put("e2e_latency_p50_ms", e2e.getTotalCount() == 0 ? Double.NaN : e2e.getValueAtPercentile(50) / 1000.0);
        metrics.put("e2e_latency_p99_ms", e2e.getTotalCount() == 0 ? Double.NaN : e2e.getValueAtPercentile(99) / 1000.0);
        metrics.put("e2e_latency_p999_ms", e2e.getTotalCount() == 0 ? Double.NaN : e2e.getValueAtPercentile(99.9) / 1000.0);
        metrics.put("e2e_latency_max_ms", e2e.getMaxValue() / 1000.0);
        metrics.put("http_latency_p99_ms", http.getTotalCount() == 0 ? Double.NaN : http.getValueAtPercentile(99) / 1000.0);
        metrics.put("e2e_latency_p99_ms_first_step", firstStep.getTotalCount() == 0 ? Double.NaN
                : firstStep.getValueAtPercentile(99) / 1000.0);
        metrics.put("requests_not_delivered", undelivered);

        if (hot != null) {
            hotAccount(hot, firstArrivalUs);
        }
    }

    private void hotAccount(String hot, Map<UUID, Long> firstArrivalUs) {
        List<Long> arrivals = new ArrayList<>();
        for (DbSnapshot.Re r : in.db.re) {
            if (r.account().toString().equals(hot) && !"DUPLICATE".equals(r.outcome())) {
                arrivals.add(r.receivedMs());
            }
        }
        arrivals.sort(Long::compare);
        if (arrivals.size() > 2) {
            double seconds = (arrivals.get(arrivals.size() - 1) - arrivals.get(0)) / 1000.0;
            metrics.put("hot_account_rate", Stats.round((arrivals.size() - 1) / Math.max(0.001, seconds), 3));
        }
        metrics.put("hot_account_events", arrivals.size());
        Map<UUID, UUID> accountByTx = new HashMap<>();
        for (DbSnapshot.Tx t : in.db.tx) {
            accountByTx.put(t.id(), t.account());
        }
        Histogram others = Stats.histogram();
        long from = (in.windowStartMs + (long) (in.warmupSec * 1000)) * 1000;
        for (RequestRecord r : in.requests) {
            if (!r.ok() || r.txIds().length == 0 || r.intendedUs() < from) {
                continue;
            }
            boolean touchesHot = false;
            long arrival = 0;
            boolean all = true;
            for (String id : r.txIds()) {
                UUID btx = UUID.fromString(id);
                touchesHot |= hot.equals(String.valueOf(accountByTx.get(btx)));
                Long a = firstArrivalUs.get(btx);
                if (a == null) {
                    all = false;
                    break;
                }
                arrival = Math.max(arrival, a);
            }
            if (all && !touchesHot) {
                Stats.record(others, arrival - r.intendedUs());
            }
        }
        metrics.put("non_hot_e2e_p99_ms", others.getTotalCount() == 0 ? Double.NaN : others.getValueAtPercentile(99) / 1000.0);
    }

    // ------------------------------------------------------------- throughput

    private void throughput(Map<UUID, Long> firstArrivalUs) {
        long base = in.windowStartMs / 1000;
        long end = Math.max(in.drainEndMs, in.windowEndMs) / 1000 + 1;
        int n = (int) Math.max(1, end - base + 1);
        n = Math.min(n, 4 * 3600);
        double[] sent = new double[n];
        double[] ok = new double[n];
        double[] committed = new double[n];
        double[] delivered = new double[n];
        double[] failed = new double[n];
        for (RequestRecord r : in.requests) {
            add(sent, r.startUs() / 1_000_000 - base);
            if (r.ok()) {
                add(ok, r.endUs() / 1_000_000 - base);
            }
        }
        long shift = in.containerToHostUs / 1000;
        for (DbSnapshot.Tx t : in.db.tx) {
            add(committed, (t.createdMs() + shift) / 1000 - base);
        }
        for (long arrival : firstArrivalUs.values()) {
            add(delivered, arrival / 1_000_000 - base);
        }
        for (DbSnapshot.Oe o : in.db.oe) {
            if ("FAILED".equals(o.status())) {
                add(failed, (o.updatedMs() + shift) / 1000 - base);
            }
        }
        Map<String, Object> series = new LinkedHashMap<>();
        series.put("t0", base * 1000);
        series.put("sent", sent);
        series.put("ok", ok);
        series.put("committed", committed);
        series.put("delivered", delivered);
        series.put("failed", failed);
        series.put("windowEndSec", (in.windowEndMs / 1000) - base);
        out.put("throughput", series);

        int from = (int) Math.min(n - 1, in.warmupSec);
        int to = (int) Math.min(n - 1, (in.windowEndMs / 1000) - base);
        metrics.put("delivered_rate", Stats.round(avg(delivered, from, to), 2));
        metrics.put("committed_rate", Stats.round(avg(committed, from, to), 2));

        // Saturated throughput: seconds with a real backlog (more PENDING rows than one poll can take)
        double backlogThreshold = Math.max(1, in.replicas) * in.batchSize;
        double sum = 0;
        int count = 0;
        for (Map<String, Object> s : in.dbSamples) {
            long sec = ((Number) s.get("t")).longValue() / 1000 - base;
            if (sec < from || sec >= n) {
                continue;
            }
            Object pending = ((Map<?, ?>) s.getOrDefault("status", Map.of())).get("PENDING");
            if (pending instanceof Number p && p.doubleValue() > backlogThreshold) {
                sum += delivered[(int) sec];
                count++;
            }
        }
        double saturated = count >= 5 ? sum / count : Double.NaN;
        metrics.put("saturated_seconds", count);
        metrics.put("throughput_saturated", Stats.round(saturated, 2));
        metrics.put("throughput_per_replica", Stats.round(saturated / Math.max(1, in.replicas), 2));

        if ("steps".equals(in.scenario.load.shape)) {
            List<Map<String, Object>> steps = new ArrayList<>();
            double acc = 0;
            double best = 0;
            for (Scenario.Step step : in.scenario.load.steps) {
                int a = (int) (acc + step.seconds / 2);
                int b = (int) (acc + step.seconds);
                double rate = avg(delivered, Math.min(a, n - 1), Math.min(b, n - 1));
                best = Math.max(best, rate);
                steps.add(Map.of("requestRate", step.rate, "deliveredRate", Stats.round(rate, 2)));
                acc += step.seconds;
            }
            out.put("steps", steps);
            metrics.put("throughput_max", Stats.round(best, 2));
            metrics.put("throughput_max_per_replica", Stats.round(best / Math.max(1, in.replicas), 2));
        }
    }

    private static void add(double[] series, long index) {
        if (index >= 0 && index < series.length) {
            series[(int) index]++;
        }
    }

    private static double avg(double[] series, int from, int to) {
        if (to <= from) {
            return Double.NaN;
        }
        double s = 0;
        for (int i = from; i < to; i++) {
            s += series[i];
        }
        return s / (to - from);
    }

    // ------------------------------------------------------------- stages and model

    private void stagesAndModel() {
        Map<String, Long> committedByBtx = new HashMap<>();
        Map<String, Map<String, Object>> claimed = new HashMap<>();
        Map<String, Long> turn = new HashMap<>();
        Map<String, Long> start = new HashMap<>();
        Map<String, Long> delivered = new HashMap<>();
        Histogram commitToClaim = Stats.histogram();
        Histogram claimToStart = Stats.histogram();
        Histogram handler = Stats.histogram();
        Histogram endToMark = Stats.histogram();
        Histogram brokerToConsumer = Stats.histogram();
        Histogram renewToStart = Stats.histogram();
        Histogram claimDur = Stats.histogram();
        Map<String, List<Map<String, Object>>> batchesByNode = new HashMap<>();
        long batchSlots = 0;
        long batchFill = 0;
        for (Map<String, Object> e : in.trace) {
            String ph = String.valueOf(e.get("ph"));
            long t = ((Number) e.get("t")).longValue();
            String key = e.get("id") + "#" + e.get("att");
            switch (ph) {
                case "PUBLISH_COMMITTED" -> committedByBtx.put(String.valueOf(e.get("btx")), t);
                case "CLAIMED" -> {
                    claimed.put(key, e);
                    Long c = committedByBtx.get(String.valueOf(e.get("btx")));
                    if (c != null && Integer.valueOf(1).equals(num(e.get("att")))) {
                        Stats.record(commitToClaim, t - c);
                    }
                }
                case "HANDLER_TURN" -> turn.put(String.valueOf(e.get("id")), t);
                case "HANDLER_START" -> {
                    start.put(String.valueOf(e.get("id")), t);
                    Map<String, Object> c = claimed.get(key);
                    if (c != null) {
                        Stats.record(claimToStart, t - ((Number) c.get("t")).longValue());
                    }
                    Long r = turn.get(String.valueOf(e.get("id")));
                    if (r != null) {
                        Stats.record(renewToStart, t - r);
                    }
                }
                case "DELIVERED" -> {
                    if (e.get("us") instanceof Number us) {
                        Stats.record(handler, us.longValue());
                    }
                    delivered.put(String.valueOf(e.get("id")), t);
                }
                case "MARK_PUBLISHED" -> {
                    Long d = delivered.get(String.valueOf(e.get("id")));
                    if (d != null) {
                        Stats.record(endToMark, t - d);
                    }
                }
                case "RECEIVED" -> {
                    if (e.get("kts") instanceof Number kts) {
                        Stats.record(brokerToConsumer, t - (kts.longValue() * 1000 + in.containerToHostUs));
                    }
                }
                case "CLAIM_BATCH" -> {
                    if (e.get("dur") instanceof Number d) {
                        Stats.record(claimDur, d.longValue());
                    }
                    batchesByNode.computeIfAbsent(String.valueOf(e.get("node")), k -> new ArrayList<>()).add(e);
                    batchSlots += ((Number) e.get("max")).longValue();
                    batchFill += ((Number) e.get("size")).longValue();
                }
                default -> {
                }
            }
        }
        Map<String, Object> stages = new LinkedHashMap<>();
        stages.put("commitToClaim", Stats.percentilesMs(commitToClaim));
        stages.put("claimToHandlerStart", Stats.percentilesMs(claimToStart));
        stages.put("handler", Stats.percentilesMs(handler));
        stages.put("handlerEndToMark", Stats.percentilesMs(endToMark));
        stages.put("brokerToConsumer", Stats.percentilesMs(brokerToConsumer));
        stages.put("claimQuery", Stats.percentilesMs(claimDur));
        out.put("stages", stages);

        // Measured poll cycle: time between consecutive full batches of one node.
        List<Long> cycles = new ArrayList<>();
        for (List<Map<String, Object>> batches : batchesByNode.values()) {
            for (int i = 1; i < batches.size(); i++) {
                Map<String, Object> prev = batches.get(i - 1);
                if (num(prev.get("size")).equals(num(prev.get("max")))) {
                    cycles.add(((Number) batches.get(i).get("t")).longValue() - ((Number) prev.get("t")).longValue());
                }
            }
        }
        double handlerMean = handler.getTotalCount() == 0 ? Double.NaN : handler.getMean() / 1e6;
        double completion = (endToMark.getTotalCount() == 0 ? 0 : endToMark.getMean() / 1e6)
                + (renewToStart.getTotalCount() == 0 ? 0 : renewToStart.getMean() / 1e6);
        double claimP50 = claimDur.getTotalCount() == 0 ? 0 : claimDur.getValueAtPercentile(50) / 1e6;
        // Per batch. With a backlog a poll claims up to maxBatchesPerPoll full batches back to back and
        // sleeps poll-interval once, so each batch carries 1/maxBatchesPerPoll of the sleep (before
        // 1.1's max-batches-per-poll, one batch per poll: the whole interval).
        double cycleModel = claimP50 + in.batchSize * (handlerMean + completion)
                + in.pollIntervalSec / Math.max(1, in.maxBatchesPerPoll);
        Map<String, Object> model = new LinkedHashMap<>();
        model.put("batch", in.batchSize);
        model.put("poll_interval", in.pollIntervalSec);
        model.put("poll_interval_ms", in.pollIntervalSec * 1000);
        model.put("handler_latency_mean", Stats.round(handlerMean, 6));
        model.put("handler_latency_p99", handler.getTotalCount() == 0 ? Double.NaN : handler.getValueAtPercentile(99) / 1e6);
        model.put("handler_latency_p99_ms", handler.getTotalCount() == 0 ? Double.NaN : handler.getValueAtPercentile(99) / 1e3);
        model.put("completion_writes", Stats.round(completion, 6));
        model.put("claim_p50", Stats.round(claimP50, 6));
        model.put("cycle", Stats.round(cycleModel, 4));
        model.put("cycle_measured", cycles.isEmpty() ? Double.NaN : Stats.round(Stats.median(cycles) / 1e6, 4));
        model.put("replicas", in.replicas);
        model.put("max_claims", in.maxClaimsPerAggregate);
        model.put("max_batches_per_poll", in.maxBatchesPerPoll);
        long[] deep = deepPreload();
        if (deep[1] > 0) {
            model.put("deep_accounts", deep[1]);
            model.put("deep_rows", deep[0]);
        }
        model.put("predicted_replica_rate", Stats.round(in.batchSize / cycleModel, 2));
        model.put("predicted_account_rate", Stats.round(1 / cycleModel, 3));
        model.put("batch_fill", batchSlots == 0 ? Double.NaN : Stats.round((double) batchFill / batchSlots, 3));
        model.put("handler_samples", handler.getTotalCount());
        out.put("model", model);
    }

    private static Integer num(Object o) {
        return o instanceof Number n ? n.intValue() : null;
    }

    // ------------------------------------------------------------- backlog

    private void backlog() {
        double maxPending = 0;
        double maxAge = 0;
        double maxLag = 0;
        long drainedAt = 0;
        List<double[]> series = new ArrayList<>();
        Map<Long, Double> lagBySec = new HashMap<>();
        for (Map<String, Object> k : in.kafkaSamples) {
            double lag = ((Number) k.get("lag")).doubleValue();
            maxLag = Math.max(maxLag, lag);
            lagBySec.put(((Number) k.get("t")).longValue() / 1000, lag);
        }
        for (Map<String, Object> s : in.dbSamples) {
            Map<?, ?> st = (Map<?, ?>) s.getOrDefault("status", Map.of());
            double pending = st.get("PENDING") instanceof Number p ? p.doubleValue() : 0;
            double processing = st.get("PROCESSING") instanceof Number p ? p.doubleValue() : 0;
            double failed = st.get("FAILED") instanceof Number p ? p.doubleValue() : 0;
            double published = st.get("PUBLISHED") instanceof Number p ? p.doubleValue() : 0;
            double age = s.get("oldestPendingSec") instanceof Number a ? a.doubleValue() : 0;
            long t = ((Number) s.get("t")).longValue();
            maxPending = Math.max(maxPending, pending);
            maxAge = Math.max(maxAge, age);
            if (t >= in.windowEndMs && drainedAt == 0 && pending + processing == 0) {
                drainedAt = t;
            }
            series.add(new double[]{(t - in.windowStartMs) / 1000.0, pending, processing, failed, published, age,
                    lagBySec.getOrDefault(t / 1000, Double.NaN)});
        }
        out.put("backlog", series);
        metrics.put("backlog_max_pending", maxPending);
        metrics.put("oldest_pending_max_sec", Stats.round(maxAge, 2));
        metrics.put("kafka_lag_max", maxLag);
        metrics.put("drain_time_sec", drainedAt == 0 ? Double.NaN : Stats.round((drainedAt - in.windowEndMs) / 1000.0, 1));
        if (in.preloadRows > 0) {
            long empty = 0;
            for (Map<String, Object> s : in.dbSamples) {
                Map<?, ?> st = (Map<?, ?>) s.getOrDefault("status", Map.of());
                double pending = st.get("PENDING") instanceof Number p ? p.doubleValue() : 0;
                double processing = st.get("PROCESSING") instanceof Number p ? p.doubleValue() : 0;
                if (pending + processing == 0 && ((Number) s.get("t")).longValue() > in.windowStartMs) {
                    empty = ((Number) s.get("t")).longValue();
                    break;
                }
            }
            long[] deep = deepPreload();
            if (deep[0] > 0) {
                metrics.put("deep_drain_rate", deepDrainRate(in.dbSamples, deep[0], in.windowStartMs));
            }
            if (empty > 0) {
                metrics.put("drain_rate", Stats.round(in.preloadRows / ((empty - in.windowStartMs) / 1000.0), 2));
                metrics.put("drain_rate_per_replica", Stats.round(in.preloadRows / ((empty - in.windowStartMs) / 1000.0)
                        / Math.max(1, in.replicas), 2));
            }
        }
    }

    /**
     * {rows, accounts} of the preload groups with more than one version per account (S23's deep
     * accounts); {0, 0} without such groups.
     */
    private long[] deepPreload() {
        long rows = 0;
        long accounts = 0;
        if (in.scenario != null && in.scenario.preload != null) {
            for (var g : in.scenario.preload.groups) {
                if (g.rows > g.accounts) {
                    rows += g.rows;
                    accounts += g.accounts;
                }
            }
        }
        return new long[] {rows, accounts};
    }

    /**
     * S23: the drain rate once only the deep accounts are left, events/s for the cluster. Their
     * events are the newest, so the single-event accounts drain first; this measures the backlog's
     * slope from 90% to 10% of the deep rows, where per-aggregate ordering is the limit. NaN when
     * the backlog never got that low.
     */
    static double deepDrainRate(List<Map<String, Object>> dbSamples, long deepRows, long fromMs) {
        long from = 0;
        long to = 0;
        for (Map<String, Object> s : dbSamples) {
            long t = ((Number) s.get("t")).longValue();
            if (t < fromMs) {
                continue;
            }
            Map<?, ?> st = (Map<?, ?>) s.getOrDefault("status", Map.of());
            double open = (st.get("PENDING") instanceof Number p ? p.doubleValue() : 0)
                    + (st.get("PROCESSING") instanceof Number p ? p.doubleValue() : 0);
            if (from == 0 && open <= 0.9 * deepRows) {
                from = t;
            }
            if (from != 0 && open <= 0.1 * deepRows) {
                to = t;
                break;
            }
        }
        if (from == 0 || to <= from) {
            return Double.NaN;
        }
        return Stats.round(0.8 * deepRows / ((to - from) / 1000.0), 2);
    }

    // ------------------------------------------------------------- claim query panel (L9)

    /** CLAIM_BATCH durations per 10s window against the PENDING depth at that time. */
    private void claimQuery() {
        TreeMap<Long, Histogram> windows = new TreeMap<>();
        Histogram all = Stats.histogram();
        long batches = 0;
        for (Map<String, Object> e : in.trace) {
            if (!"CLAIM_BATCH".equals(e.get("ph")) || !(e.get("dur") instanceof Number d)) {
                continue;
            }
            long t = ((Number) e.get("t")).longValue();
            long w = Math.floorDiv(t / 1000 - in.windowStartMs, 10_000);
            Stats.record(windows.computeIfAbsent(w, k -> Stats.histogram()), d.longValue());
            Stats.record(all, d.longValue());
            batches++;
        }
        if (batches == 0) {
            return;
        }
        TreeMap<Long, Double> pendingAt = new TreeMap<>();
        for (Map<String, Object> s : in.dbSamples) {
            Map<?, ?> st = (Map<?, ?>) s.getOrDefault("status", Map.of());
            pendingAt.put(((Number) s.get("t")).longValue(), st.get("PENDING") instanceof Number p ? p.doubleValue() : 0.0);
        }
        List<double[]> series = new ArrayList<>();
        double maxPending = 0;
        for (Map.Entry<Long, Histogram> w : windows.entrySet()) {
            long mid = in.windowStartMs + w.getKey() * 10_000 + 5_000;
            Map.Entry<Long, Double> p = pendingAt.floorEntry(mid);
            if (p == null) {
                p = pendingAt.ceilingEntry(mid);
            }
            double pending = p == null ? Double.NaN : p.getValue();
            if (!Double.isNaN(pending)) {
                maxPending = Math.max(maxPending, pending);
            }
            Histogram h = w.getValue();
            series.add(new double[]{w.getKey() * 10.0, h.getValueAtPercentile(50) / 1000.0, h.getValueAtPercentile(99) / 1000.0,
                    h.getTotalCount(), pending});
        }
        Histogram deep = Stats.histogram();
        for (double[] w : series) {
            // windows before the start hold JVM warm-up claims, not the deep backlog
            if (maxPending > 0 && w[0] >= 0 && w[4] >= maxPending / 2) {
                Histogram h = windows.get((long) (w[0] / 10));
                if (h != null) {
                    deep.add(h);
                }
            }
        }
        Map<String, Object> panel = new LinkedHashMap<>();
        panel.put("windows", series);
        panel.put("all", Stats.percentilesMs(all));
        out.put("claimQuery", panel);
        metrics.put("claim_batches", batches);
        metrics.put("claim_p50_ms", all.getValueAtPercentile(50) / 1000.0);
        metrics.put("claim_p99_ms", all.getValueAtPercentile(99) / 1000.0);
        metrics.put("claim_p99_ms_deep", deep.getTotalCount() == 0 ? Double.NaN : deep.getValueAtPercentile(99) / 1000.0);
    }

    // ------------------------------------------------------------- utilization and bottleneck

    private void utilization() {
        // CPU per container, normalized by its limit
        Map<String, List<Double>> cpu = new LinkedHashMap<>();
        List<double[]> vm = new ArrayList<>();
        Map<String, List<double[]>> cpuSeries = new LinkedHashMap<>();
        for (Map<String, Object> s : in.dockerSamples) {
            long t = ((Number) s.get("t")).longValue();
            double total = 0;
            for (Object o : (List<?>) s.get("containers")) {
                Map<?, ?> c = (Map<?, ?>) o;
                String name = String.valueOf(c.get("name"));
                double pct = ((Number) c.get("cpu")).doubleValue();
                total += pct;
                cpu.computeIfAbsent(name, k -> new ArrayList<>()).add(pct);
                cpuSeries.computeIfAbsent(name, k -> new ArrayList<>()).add(new double[]{(t - in.windowStartMs) / 1000.0, pct});
            }
            vm.add(new double[]{(t - in.windowStartMs) / 1000.0, total / Math.max(1, in.vmCpus)});
        }
        Map<String, Object> cpuSummary = new LinkedHashMap<>();
        Map<String, Double> utilByGroup = new LinkedHashMap<>();
        Map<String, Double> p90UtilByGroup = new LinkedHashMap<>();
        for (Map.Entry<String, List<Double>> e : cpu.entrySet()) {
            double limit = in.limits.containsKey(e.getKey()) && in.limits.get(e.getKey()).get("cpus") instanceof Number n
                    && n.doubleValue() > 0 ? n.doubleValue() : 1;
            double avg = Stats.mean(e.getValue());
            double max = e.getValue().stream().mapToDouble(Double::doubleValue).max().orElse(0);
            double util = avg / (limit * 100);
            cpuSummary.put(e.getKey(), Map.of("avgPct", Stats.round(avg, 1), "maxPct", Stats.round(max, 1),
                    "limitCpus", limit, "util", Stats.round(util, 3)));
            String group = e.getKey().replaceAll("^perflab-", "").replaceAll("-\\d+$", "");
            utilByGroup.merge(group, util, Math::max);
            p90UtilByGroup.merge(group, percentile(e.getValue(), 0.9) / (limit * 100), Math::max);
        }
        out.put("cpu", cpuSummary);
        out.put("cpuSeries", cpuSeries);
        out.put("vmCpu", vm);

        // Connection pools per replica, both from the Prometheus scrape (see pool())
        Map<String, Object> appPool = pool(in.promSamples, in.nodeSamples, in.windowStartMs, APP_POOL);
        Map<String, Object> outboxPool = pool(in.promSamples, in.nodeSamples, in.windowStartMs, OUTBOX_POOL);
        double hikariWorst = ((Number) appPool.get("worstWaitingShare")).doubleValue();
        double outboxPoolWorst = ((Number) outboxPool.get("worstWaitingShare")).doubleValue();
        out.put("hikari", appPool.get("series"));
        out.put("hikariSummary", appPool.get("summary"));
        out.put("outboxPool", outboxPool.get("series"));
        out.put("outboxPoolSummary", outboxPool.get("summary"));

        Map<String, List<double[]>> partitions = new LinkedHashMap<>();
        for (Map<String, Object> s : in.nodeSamples) {
            String name = String.valueOf(s.get("name"));
            double t = (((Number) s.get("t")).longValue() - in.windowStartMs) / 1000.0;
            double start = s.get("partitionStart") instanceof Number a ? a.doubleValue() : -1;
            double end = s.get("partitionEnd") instanceof Number b ? b.doubleValue() : -1;
            partitions.computeIfAbsent(name, k -> new ArrayList<>()).add(new double[]{t, Boolean.TRUE.equals(s.get("down")) ? -2 : start, end});
        }
        out.put("partitions", partitions);

        // Per-replica throughput and relay busy share from Prometheus counters
        Map<String, List<Map<String, Object>>> byContainer = new LinkedHashMap<>();
        for (Map<String, Object> s : in.promSamples) {
            byContainer.computeIfAbsent(String.valueOf(s.get("container")), k -> new ArrayList<>()).add(s);
        }
        Map<String, Object> perReplica = new LinkedHashMap<>();
        Map<String, List<double[]>> perReplicaSeries = new LinkedHashMap<>();
        double busyWorst = 0;
        for (Map.Entry<String, List<Map<String, Object>>> e : byContainer.entrySet()) {
            if (e.getKey().equals("consumer")) {
                continue;
            }
            List<Map<String, Object>> list = e.getValue();
            Map<String, Object> first = list.get(0);
            Map<String, Object> last = list.get(list.size() - 1);
            double seconds = (((Number) last.get("t")).longValue() - ((Number) first.get("t")).longValue()) / 1000.0;
            double published = diff(first, last, "outbox_events_published_total");
            double busy = diff(first, last, "outbox_dispatch_latency_seconds_sum");
            double rate = seconds > 0 ? published / seconds : Double.NaN;
            double busyShare = seconds > 0 ? busy / seconds : Double.NaN;
            busyWorst = Math.max(busyWorst, Double.isNaN(busyShare) ? 0 : busyShare);
            perReplica.put(e.getKey(), Map.of("publishedPerSec", Stats.round(rate, 2), "handlerBusyShare",
                    Stats.round(busyShare, 3)));
            List<double[]> series = new ArrayList<>();
            for (int i = 1; i < list.size(); i++) {
                double dt = (((Number) list.get(i).get("t")).longValue() - ((Number) list.get(i - 1).get("t")).longValue()) / 1000.0;
                double dp = diff(list.get(i - 1), list.get(i), "outbox_events_published_total");
                if (dt > 0 && dp >= 0) {
                    series.add(new double[]{(((Number) list.get(i).get("t")).longValue() - in.windowStartMs) / 1000.0, dp / dt});
                }
            }
            perReplicaSeries.put(e.getKey(), series);
        }
        out.put("perReplica", perReplica);
        out.put("perReplicaSeries", perReplicaSeries);

        // Database
        List<double[]> dbSeries = new ArrayList<>();
        Map<String, Object> prev = null;
        double maxLockWaits = 0;
        for (Map<String, Object> s : in.dbSamples) {
            double waiting = 0;
            for (Map.Entry<?, ?> l : ((Map<?, ?>) s.getOrDefault("locks", Map.of())).entrySet()) {
                if (String.valueOf(l.getKey()).contains("waiting")) {
                    waiting += ((Number) l.getValue()).doubleValue();
                }
            }
            maxLockWaits = Math.max(maxLockWaits, waiting);
            double commits = 0;
            if (prev != null) {
                double dt = (((Number) s.get("t")).longValue() - ((Number) prev.get("t")).longValue()) / 1000.0;
                commits = dt > 0 ? diff(prev, s, "xact_commit") / dt : 0;
            }
            dbSeries.add(new double[]{(((Number) s.get("t")).longValue() - in.windowStartMs) / 1000.0, commits, waiting,
                    s.get("deadlocks") instanceof Number d ? d.doubleValue() : 0,
                    s.get("relayInstances") instanceof Number r ? r.doubleValue() : 0,
                    s.get("liveInstances") instanceof Number l ? l.doubleValue() : 0});
            prev = s;
        }
        out.put("db", dbSeries);
        metrics.put("deadlocks", InvariantChecker.delta(in.dbSamples, "deadlocks"));
        metrics.put("lock_waits_max", maxLockWaits);

        // Host health (8.3): above 85% the numbers measure the machine, not the library.
        List<Double> vmUtil = new ArrayList<>();
        for (double[] v : vm) {
            vmUtil.add(v[1]);
        }
        List<Double> hostCpu = new ArrayList<>();
        for (Map<String, Object> h : in.hostSamples) {
            if (h.get("cpu") instanceof Number c && c.doubleValue() >= 0) {
                hostCpu.add(c.doubleValue());
            }
        }
        double vmP90 = percentile(vmUtil, 0.9);
        double hostP90 = percentile(hostCpu, 0.9);
        metrics.put("vm_cpu_p90_pct", Stats.round(vmP90, 1));
        metrics.put("host_cpu_p90_pct", Stats.round(hostP90, 1));
        metrics.put("machine_overloaded", vmP90 > 85 || hostP90 > 85);

        // Bottleneck: the stage closest to saturation
        Map<String, Object> model = (Map<String, Object>) out.get("model");
        double predicted = model == null ? Double.NaN : ((Number) model.get("predicted_replica_rate")).doubleValue();
        double sat = ((Number) metrics.getOrDefault("throughput_saturated", Double.NaN)).doubleValue();
        double relayUtil = Double.isNaN(sat) || Double.isNaN(predicted) ? Double.NaN
                : sat / (Math.max(1, in.replicas) * predicted);
        double lagMax = ((Number) metrics.get("kafka_lag_max")).doubleValue();
        List<Map<String, Object>> stagesUtil = new ArrayList<>();
        addStage(stagesUtil, "load generator", ((Number) metrics.get("schedule_lag_p99_ms")).doubleValue() > 100 ? 1.0
                : ((Number) metrics.get("schedule_lag_p99_ms")).doubleValue() / 100, "schedule lag p99 "
                + metrics.get("schedule_lag_p99_ms") + " ms");
        addStage(stagesUtil, "nginx", utilByGroup.getOrDefault("nginx", 0.0), "CPU share of its limit");
        addStage(stagesUtil, "ledger-service CPU", utilByGroup.getOrDefault("ledger-service", 0.0), "busiest replica, CPU share of its limit");
        addStage(stagesUtil, "application pool (Hikari)", hikariWorst, "share of samples with threads waiting for a connection (worst replica)");
        if (!((Map<?, ?>) outboxPool.get("series")).isEmpty()) {
            addStage(stagesUtil, "outbox pool (Hikari)", outboxPoolWorst,
                    "share of samples with outbox threads waiting for a connection (worst replica)");
        }
        addStage(stagesUtil, "postgres", utilByGroup.getOrDefault("postgres", 0.0), "CPU share of its limit");
        addStage(stagesUtil, "relay poll cycle", Double.isNaN(relayUtil) ? (busyWorst) : relayUtil,
                Double.isNaN(relayUtil) ? "handler busy share (no saturated period)"
                        : "saturated delivered rate / (replicas x model rate " + predicted + "/s)");
        addStage(stagesUtil, "kafka", utilByGroup.getOrDefault("kafka", 0.0), "CPU share of its limit");
        addStage(stagesUtil, "ledger-consumer", Math.max(utilByGroup.getOrDefault("ledger-consumer", 0.0),
                lagMax > 10_000 ? 1.0 : lagMax / 10_000), "max of CPU share and consumer lag / 10k");
        // p90, not the mean: the proxy is busy only while requests run, and the drain after them dilutes the mean.
        addStage(stagesUtil, "toxiproxy", p90UtilByGroup.getOrDefault("toxiproxy", 0.0),
                "p90 CPU share of its limit (every replica's Postgres and Kafka traffic passes through it)");
        rankStages(stagesUtil);
        Map<String, Object> bottleneck = new LinkedHashMap<>();
        bottleneck.put("stage", stagesUtil.get(0).get("stage"));
        bottleneck.put("util", stagesUtil.get(0).get("util"));
        bottleneck.put("stages", stagesUtil);
        bottleneck.put("predictedReplicaRate", predicted);
        out.put("bottleneck", bottleneck);
    }

    /** Stages of the test harness: when one of them is saturated, it limited the run, whatever the other stages say. */
    static final List<String> HARNESS_STAGES = List.of("load generator", "toxiproxy");
    static final double HARNESS_SATURATED = 0.9;

    /**
     * Busiest first, except that a saturated harness stage goes ahead of everything: the relay's util is
     * delivered rate over the model's rate, so it can pass 1 while the proxy in front of it is the real cap.
     */
    static void rankStages(List<Map<String, Object>> stages) {
        stages.sort(java.util.Comparator
                .comparing((Map<String, Object> st) -> !(HARNESS_STAGES.contains(st.get("stage"))
                        && ((Number) st.get("util")).doubleValue() >= HARNESS_SATURATED))
                .thenComparing(st -> -((Number) st.get("util")).doubleValue()));
    }

    private static void addStage(List<Map<String, Object>> list, String stage, double util, String basis) {
        list.add(new LinkedHashMap<>(Map.of("stage", stage, "util", Stats.round(Double.isNaN(util) ? 0 : util, 3), "basis", basis)));
    }

    private static double diff(Map<String, Object> a, Map<String, Object> b, String key) {
        double x = a.get(key) instanceof Number n ? n.doubleValue() : 0;
        double y = b.get(key) instanceof Number n ? n.doubleValue() : 0;
        return y - x;
    }

    private static double percentile(List<Double> values, double p) {
        if (values.isEmpty()) {
            return 0;
        }
        List<Double> sorted = values.stream().sorted().toList();
        return sorted.get((int) Math.min(sorted.size() - 1, Math.floor(p * sorted.size())));
    }
}
