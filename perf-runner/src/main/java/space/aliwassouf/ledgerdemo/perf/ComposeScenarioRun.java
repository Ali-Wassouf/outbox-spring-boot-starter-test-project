package space.aliwassouf.ledgerdemo.perf;

import space.aliwassouf.ledgerdemo.perf.analysis.DbSnapshot;
import space.aliwassouf.ledgerdemo.perf.analysis.InvariantChecker;
import space.aliwassouf.ledgerdemo.perf.analysis.MetricsAggregator;
import space.aliwassouf.ledgerdemo.perf.cluster.ComposeCluster;
import space.aliwassouf.ledgerdemo.perf.cluster.DataSetup;
import space.aliwassouf.ledgerdemo.perf.fault.FaultInjector;
import space.aliwassouf.ledgerdemo.perf.load.KeyDistribution;
import space.aliwassouf.ledgerdemo.perf.load.LoadGenerator;
import space.aliwassouf.ledgerdemo.perf.load.RequestRecord;
import space.aliwassouf.ledgerdemo.perf.sample.ClaimQueryProbe;
import space.aliwassouf.ledgerdemo.perf.sample.Db;
import space.aliwassouf.ledgerdemo.perf.sample.Samplers;
import space.aliwassouf.ledgerdemo.perf.scenario.Scenario;
import space.aliwassouf.ledgerdemo.perf.trace.TraceCollector;
import space.aliwassouf.ledgerdemo.perf.util.Json;
import space.aliwassouf.ledgerdemo.perf.util.Stats;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

/**
 * One repetition of one compose scenario (variant): fresh stack, setup, load window with faults,
 * drain, then the oracles and the metrics. Returns the repetition's result tree.
 */
public final class ComposeScenarioRun {

    /** Library defaults the scenario env overrides (they mirror docker-compose.yml). */
    static final Map<String, String> DEFAULT_ENV = Map.ofEntries(
            Map.entry("BATCH_SIZE", "50"), Map.entry("POLL_INTERVAL", "1s"), Map.entry("ORDERING", "PER_AGGREGATE"),
            Map.entry("MAX_CLAIMS_PER_AGGREGATE", "10"), Map.entry("PROCESSING_VISIBILITY_TIMEOUT", "5m"),
            Map.entry("HANDLER_TIMEOUT", "8s"), Map.entry("REAPER_INTERVAL", "1m"), Map.entry("RETRY_MAX_INTERVAL", "5m"),
            Map.entry("PERF_TRACE_SAMPLE_PERCENT", "1"), Map.entry("CLAIM_STRATEGY", "head-marker"),
            Map.entry("CIRCUIT_BREAKER", "true"), Map.entry("MAX_BATCHES_PER_POLL", "10"));

    /**
     * C19: release bound = shutdown grace period + poll interval + this margin (s). The clock starts
     * at SIGTERM, but the relay stops only after the web server has drained its requests (the
     * starter's lifecycle runs below the web server), and a 0.5-CPU replica takes up to ~5 s to
     * start shutting down plus ~5 s to drain under load. Measured in S7: SIGTERM to release
     * 2.5 to 11.3 s, of which the relay's own release took 0.2 to 2.1 s.
     */
    static final double RELEASE_MARGIN_SEC = 12;

    private final ComposeCluster cluster;
    private final Scenario sc;
    private final Scenario.Variant variant;
    private final Path dir;
    private final String outboxVersion;
    private final int vmCpus;

    public ComposeScenarioRun(ComposeCluster cluster, Scenario scenario, Scenario.Variant variant, Path dir,
            String outboxVersion, int vmCpus) {
        this.cluster = cluster;
        this.sc = scenario;
        this.variant = variant;
        this.dir = dir;
        this.outboxVersion = outboxVersion;
        this.vmCpus = vmCpus;
    }

    public Map<String, Object> run() throws Exception {
        Files.createDirectories(dir);
        dir.toFile().setWritable(true, false);
        Map<String, String> env = new LinkedHashMap<>(DEFAULT_ENV);
        env.putAll(sc.topology.env);
        int replicas = sc.topology.replicas;
        Scenario.Load load = sc.load;
        if (variant != null) {
            env.putAll(variant.env);
            if (variant.replicas != null) {
                replicas = variant.replicas;
            }
            if (variant.distribution != null) {
                load.distribution = variant.distribution;
            }
            if (variant.rate != null) {
                load.rate = variant.rate;
            }
            if (variant.steps != null) {
                load.steps = variant.steps;
            }
        }
        env.put("PERF_OUT_DIR", dir.toAbsolutePath().toString());
        env.put("OUTBOX_VERSION", outboxVersion);
        if (sc.audit) {
            env.put("PERF_AUDIT", "true");
        }
        int skewed = Math.min(sc.topology.skewed, replicas);
        if (skewed > 0) {
            env.put("FAKETIME", env.getOrDefault("SKEW", "+0")); // name kept: the configured skew, read below
        }
        cluster.configure(env, sc.topology.profile, skewed);

        System.out.println("  -- fresh stack (docker compose down -v)");
        cluster.down();
        if (sc.consumerOnly != null) {
            return consumerOnly(env);
        }

        List<UUID> accounts;
        if (sc.preload != null) {
            env.put("RELAY_ENABLED", "false");
            cluster.configure(env, sc.topology.profile, 0);
            cluster.up(1);
            require(cluster.waitReady(1, true, Duration.ofMinutes(4)), "stack did not become ready (migrations)");
            cluster.scale(0);
            if (sc.preload.groups.isEmpty()) {
                accounts = DataSetup.accounts(sc.preload.accounts, load.seed);
                System.out.printf("  -- preloading %,d PENDING rows over %,d accounts%n", sc.preload.pendingRows,
                        accounts.size());
                DataSetup.preloadOutbox(accounts, sc.preload.pendingRows, 64);
            } else {
                accounts = new ArrayList<>();
                List<DataSetup.Group> groups = new ArrayList<>();
                int g = 0;
                for (Scenario.PreloadGroup pg : sc.preload.groups) {
                    List<UUID> ids = DataSetup.accounts(pg.accounts, load.seed + 1000L * ++g);
                    groups.add(new DataSetup.Group(ids, pg.rows));
                    accounts.addAll(ids);
                    System.out.printf("  -- preloading %,d PENDING rows over %,d accounts (%,d deep)%n", pg.rows,
                            ids.size(), Math.max(1, pg.rows / ids.size()));
                }
                DataSetup.preloadOutbox(groups, 64);
            }
            env.put("RELAY_ENABLED", "true");
            cluster.configure(env, sc.topology.profile, skewed);
        } else {
            accounts = DataSetup.accounts(load.accounts, load.seed);
        }

        Double overdueBound = retryCeiling(env);
        try (Samplers samplers = new Samplers(cluster, overdueBound)) {
            System.out.printf("  -- starting %d replica(s): %s%n", replicas, env);
            cluster.streamLogsTo(dir);
            long startMs = System.currentTimeMillis();
            cluster.up(replicas);
            require(cluster.waitReady(replicas, true, Duration.ofMinutes(5), true), "stack did not become ready");
            if (sc.preload == null) {
                DataSetup.insertAccounts(accounts, DataSetup.OPENING_BALANCE);
            }
            Map<String, Map<String, Object>> limits = cluster.limits();
            Map<String, Object> cpuBudget = cpuBudget(limits, vmCpus);
            if (Boolean.TRUE.equals(cpuBudget.get("overcommitted"))) {
                System.out.printf("  !! the stack's CPU limits add up to %.2f CPUs on a %d-CPU Docker VM: when everything is "
                        + "busy at once, containers wait for CPU. Give Docker more CPUs (Settings, Resources)%n",
                        (Double) cpuBudget.get("limitsCpus"), vmCpus);
            }
            samplers.start(true);
            AtomicReference<Map<String, Object>> deepClaim = new AtomicReference<>();
            if (sc.claimCaptureAtSec != null) {
                long at = System.currentTimeMillis() + (long) (sc.claimCaptureAtSec * 1000);
                int batch = Integer.parseInt(env.get("BATCH_SIZE"));
                Thread.ofVirtual().name("claim-probe").start(() -> {
                    ComposeCluster.sleep(Math.max(0, at - System.currentTimeMillis()));
                    try (Connection c = Db.connect(Db.LEDGER)) {
                        Map<String, Object> m = ClaimQueryProbe.capture(c, batch, 64);
                        m.put("pendingAtCapture", ((Map<?, ?>) samplers.lastDb().getOrDefault("status", Map.of())).get("PENDING"));
                        deepClaim.set(m);
                        System.out.println("  -- claim query captured at depth " + m.get("pendingAtCapture")
                                + (Boolean.TRUE.equals(m.get("found")) ? "" : " (" + m.get("note") + ")"));
                    } catch (Exception e) {
                        deepClaim.set(Map.of("error", e.toString()));
                    }
                });
            }
            if (skewed > 0) {
                checkSkew(samplers, env.get("FAKETIME"));
            }
            FaultInjector faults = new FaultInjector(cluster, samplers, sc);
            List<String> noChaos = faults.applyChaos(sc.chaos);
            require(noChaos.isEmpty(), "replicas rejected the scenario's chaos settings " + sc.chaos + ": " + noChaos);
            ComposeCluster.sleep(2000);

            KeyDistribution keys = new KeyDistribution(accounts, load.distribution);
            Supplier<String> target = target(load.direct, samplers);
            LoadGenerator generator = new LoadGenerator();
            long windowStartMs = System.currentTimeMillis();
            double windowSec = sc.preload != null && load.durationSec <= 0 ? 0 : load.totalSeconds();
            System.out.printf("  -- load window %.0fs (%s, rate %s, %,d accounts, %s)%n", windowSec, load.shape,
                    load.shape.equals("steps") ? stepsText(load) : String.valueOf(load.rate), accounts.size(),
                    load.distribution.type);
            faults.start(windowStartMs, windowSec);
            // A rolling restart keeps the load on until every replica has been stopped once, a scale
            // sequence until its last count. The cap: per stop, a slow boot (6 min, as killOrStop's
            // readiness wait) plus the restart pause; per scale step, its readiness wait (3 min), its
            // stop timeout and its spacing.
            int replicaCount = replicas;
            double rollingSec = sc.faults.stream().filter(FaultInjector::isRolling)
                    .mapToDouble(f -> replicaCount * (360 + f.restartAfter + f.timeoutSec)).max().orElse(0);
            double sequenceSec = sc.faults.stream().filter(FaultInjector::isScaleSequence)
                    .mapToDouble(f -> f.sequence.size() * (180 + f.timeoutSec + f.every)).max().orElse(0);
            double extraSec = Math.max(rollingSec, sequenceSec);
            List<RequestRecord> requests = windowSec > 0
                    ? generator.run(load, keys, target, faults::roundInProgress, extraSec) : List.of();
            if (faults.roundInProgress()) {
                System.out.println("  !! a rolling restart or scale sequence had not finished when the load ended");
            }
            long windowEndMs = System.currentTimeMillis();
            faults.restore(replicas);
            System.out.printf("  -- window done: %,d requests; draining%n", requests.size());

            long drainEndMs = drain(samplers, windowEndMs);
            ComposeCluster.sleep(3000);
            samplers.close();

            System.out.println("  -- reading the three tables");
            DbSnapshot snapshot = DbSnapshot.load();
            Map<String, Object> appendix = appendix(Integer.parseInt(env.get("BATCH_SIZE")), deepClaim.get());
            cluster.stopAll(20);
            cluster.saveLogs(dir);
            TraceCollector.Merged trace = TraceCollector.collect(dir, samplers.hostOffsetUs(),
                    dir.resolve("trace.ndjson.gz"));
            long containerToHost = containerToHostUs(trace.clocks());

            InvariantChecker.Input ci = new InvariantChecker.Input();
            ci.db = snapshot;
            ci.trace = trace.entries();
            ci.traceDrops = trace.drops();
            ci.requests = requests;
            ci.dbSamples = samplers.db;
            ci.nodeSamples = samplers.nodes;
            ci.faults = faults.log;
            ci.agedRows = faults.agedRows;
            ci.checked = new HashSet<>(sc.invariants);
            ci.ordered = !"NONE".equals(env.get("ORDERING"));
            poison(ci);
            ci.openingBalance = DataSetup.OPENING_BALANCE;
            ci.cleanupEnabled = "true".equals(env.get("CLEANUP_ENABLED"));
            ci.runStartMs = startMs;
            ci.audit.visibilitySec = seconds(env.get("PROCESSING_VISIBILITY_TIMEOUT"));
            ci.audit.retryInitialSec = seconds(env.getOrDefault("RETRY_INITIAL_INTERVAL", "1s"));
            ci.audit.retryMultiplier = Double.parseDouble(env.getOrDefault("RETRY_MULTIPLIER", "2"));
            ci.audit.retryMaxSec = seconds(env.get("RETRY_MAX_INTERVAL"));
            ci.audit.releaseBoundSec = seconds(env.getOrDefault("SHUTDOWN_GRACE_PERIOD", "5s"))
                    + seconds(env.get("POLL_INTERVAL")) + RELEASE_MARGIN_SEC;
            ci.handlerTimeoutSec = seconds(env.get("HANDLER_TIMEOUT"));
            Map<String, Map<String, Object>> invariants = new InvariantChecker(ci).check();

            MetricsAggregator.Input mi = new MetricsAggregator.Input();
            mi.scenario = sc;
            mi.requests = requests;
            mi.db = snapshot;
            mi.trace = trace.entries();
            mi.dbSamples = samplers.db;
            mi.kafkaSamples = samplers.kafka;
            mi.nodeSamples = samplers.nodes;
            mi.promSamples = samplers.prom;
            mi.dockerSamples = samplers.docker;
            mi.hostSamples = samplers.host;
            mi.limits = limits;
            mi.windowStartMs = windowStartMs;
            mi.windowEndMs = windowEndMs;
            mi.drainEndMs = drainEndMs;
            mi.warmupSec = sc.warmupSec;
            mi.replicas = replicas;
            mi.batchSize = Integer.parseInt(env.get("BATCH_SIZE"));
            mi.pollIntervalSec = seconds(env.get("POLL_INTERVAL"));
            mi.containerToHostUs = containerToHost;
            mi.hotAccount = "hot".equals(load.distribution.type) ? keys.hotAccount() : null;
            mi.vmCpus = vmCpus;
            // totalRows: a grouped preload (S23) leaves pendingRows at 0, which skipped the drain rate
            mi.preloadRows = sc.preload == null ? 0 : sc.preload.totalRows();
            mi.maxClaimsPerAggregate = Integer.parseInt(env.getOrDefault("MAX_CLAIMS_PER_AGGREGATE", "10"));
            mi.maxBatchesPerPoll = Integer.parseInt(env.getOrDefault("MAX_BATCHES_PER_POLL", "10"));
            Map<String, Object> analysis = new MetricsAggregator(mi).compute();
            @SuppressWarnings("unchecked")
            Map<String, Object> metrics = (Map<String, Object>) analysis.get("metrics");
            Object c6counts = invariants.getOrDefault("C6", Map.of()).get("counts");
            metrics.put("wasted_attempts", c6counts instanceof Map<?, ?> cm && cm.get("wastedAttempts") instanceof Number w
                    ? w : 0);
            metrics.put("trace_drops", trace.drops());
            metrics.put("schedule_lag_max_ms_generator", generator.maxScheduleLagUs() / 1000.0);
            metrics.put("audit_rows", snapshot.audit.size());
            claimStatementMetrics(appendix, metrics);
            Map<String, Object> skew = skewPanel(samplers.nodes, windowStartMs, env.get("FAKETIME"), metrics);
            List<double[]> heap = heapSeries(samplers.nodes, windowStartMs, metrics);
            Map<String, Object> recovery = recovery(faults.log, samplers.db, windowStartMs, metrics);
            requeueMetrics(faults.requeues, metrics);

            Map<String, Object> result = new LinkedHashMap<>();
            result.put("variant", variant == null ? null : variant.name);
            result.put("replicas", replicas);
            result.put("env", env);
            result.put("windowStartMs", windowStartMs);
            result.put("windowEndMs", windowEndMs);
            result.put("drainEndMs", drainEndMs);
            result.put("invariants", invariants);
            result.putAll(analysis);
            result.put("faults", faults.log);
            result.put("clocks", trace.clocks());
            result.put("trace", Map.of("entries", trace.entries().size(), "drops", trace.drops(),
                    "parseErrors", trace.parseErrors()));
            result.put("animation", animation(trace.entries(), windowStartMs, replicas));
            result.put("nodeNames", nodeNames(samplers.nodes));
            result.put("appendix", appendix);
            result.put("limits", limits);
            result.put("cpuBudget", cpuBudget);
            result.put("audit", Map.of("enabled", snapshot.auditEnabled, "rows", snapshot.audit.size()));
            if (skew != null) {
                result.put("skew", skew);
            }
            if (!heap.isEmpty()) {
                result.put("heap", heap);
            }
            if (recovery != null) {
                result.put("recovery", recovery);
            }
            if (!faults.requeues.isEmpty()) {
                result.put("requeues", faults.requeues);
            }
            Json.writeFile(dir.resolve("db-samples.json"), Map.of("db", samplers.db, "kafka", samplers.kafka,
                    "nodes", samplers.nodes));
            summarize(invariants, metrics);
            return result;
        } catch (Exception e) {
            cluster.saveLogs(dir);
            throw e;
        } finally {
            cluster.down();
        }
    }

    private Map<String, Object> consumerOnly(Map<String, String> env) throws Exception {
        cluster.up(0, "postgres", "kafka", "kafka-init");
        ComposeCluster.sleep(5000);
        List<UUID> accounts = DataSetup.accounts(sc.consumerOnly.accounts, 7);
        System.out.printf("  -- preloading the topic with %,d messages%n", sc.consumerOnly.messages);
        DataSetup.preloadTopic(accounts, sc.consumerOnly.messages);
        try (Samplers samplers = new Samplers(cluster, null)) {
            samplers.start(false);
            long start = System.currentTimeMillis();
            cluster.up(0, "ledger-consumer");
            long end = 0;
            long deadline = start + (long) (sc.drainTimeoutSec * 1000);
            long received = 0;
            while (System.currentTimeMillis() < deadline) {
                ComposeCluster.sleep(1000);
                try (Connection c = Db.connect(Db.CONSUMER)) {
                    received = Db.scalar(c, "select count(*) from received_event");
                } catch (Exception e) {
                    continue; // consumer still migrating
                }
                if (received >= sc.consumerOnly.messages) {
                    end = System.currentTimeMillis();
                    break;
                }
            }
            long firstReceived;
            try (Connection c = Db.connect(Db.CONSUMER)) {
                firstReceived = Db.scalar(c, "select (extract(epoch from min(received_at)) * 1000)::bigint from received_event");
            }
            double seconds = ((end == 0 ? System.currentTimeMillis() : end) - firstReceived) / 1000.0;
            Map<String, Object> metrics = new LinkedHashMap<>();
            metrics.put("messages", sc.consumerOnly.messages);
            metrics.put("received", received);
            metrics.put("consumer_rate", Stats.round(received / Math.max(0.001, seconds), 1));
            metrics.put("drain_seconds", Stats.round(seconds, 1));
            metrics.put("completed", end > 0);
            Map<String, Object> result = new LinkedHashMap<>();
            result.put("env", env);
            result.put("metrics", metrics);
            result.put("invariants", Map.of());
            result.put("kafka", samplers.kafka);
            System.out.printf("  -- consumer drained %,d messages in %.1fs: %.0f msg/s%n", received, seconds,
                    received / Math.max(0.001, seconds));
            return result;
        } finally {
            cluster.stopAll(10);
            cluster.down();
        }
    }

    private long drain(Samplers samplers, long windowEndMs) {
        long deadline = windowEndMs + (long) (sc.drainTimeoutSec * 1000);
        int quiet = 0;
        while (System.currentTimeMillis() < deadline) {
            ComposeCluster.sleep(1000);
            Map<String, Object> db = samplers.lastDb();
            Map<?, ?> status = (Map<?, ?>) db.getOrDefault("status", Map.of());
            long open = num(status.get("PENDING")) + num(status.get("PROCESSING"));
            long lag = num(samplers.lastKafka().get("lag"));
            if (open == 0 && lag == 0) {
                if (++quiet >= 3) {
                    return System.currentTimeMillis();
                }
            } else {
                quiet = 0;
            }
        }
        System.out.println("  !! drain timeout: backlog still open; C1 will report what is stuck");
        return System.currentTimeMillis();
    }

    /**
     * L9: the claim statement's own execution time in PostgreSQL (pg_stat_statements), whole run and
     * while the backlog was deep. CLAIM_BATCH on the replica also counts the successors query,
     * building the entities and any CPU throttling of the container, so it can't tell the query apart.
     */
    static void claimStatementMetrics(Map<String, Object> appendix, Map<String, Object> metrics) {
        if (appendix.get("claimQuery") instanceof Map<?, ?> live && live.get("statement") instanceof Map<?, ?> st) {
            metrics.put("claim_db_mean_ms", number(st.get("mean_ms")));
            metrics.put("claim_db_max_ms", number(st.get("max_ms")));
        }
        if (appendix.get("claimQueryDeep") instanceof Map<?, ?> deep && deep.get("statement") instanceof Map<?, ?> st) {
            metrics.put("claim_db_deep_mean_ms", number(st.get("mean_ms")));
        }
    }

    private static double number(Object o) {
        if (o instanceof Number n) {
            return n.doubleValue();
        }
        return o == null ? Double.NaN : Double.parseDouble(o.toString());
    }

    private Map<String, Object> appendix(int batchSize, Map<String, Object> deepClaim) {
        Map<String, Object> a = new LinkedHashMap<>();
        try (Connection c = Db.connect(Db.LEDGER)) {
            a.put("topStatements", Db.query(c, "select calls, round(total_exec_time::numeric, 1) as total_ms, "
                    + "round(mean_exec_time::numeric, 3) as mean_ms, rows, left(query, 300) as query "
                    + "from pg_stat_statements where dbid = (select oid from pg_database where datname = 'ledger') "
                    + "order by total_exec_time desc limit 15"));
            // L9: the library's own claim statement (/* outbox_claim */) when pg_stat_statements has it;
            // the plan captured while the backlog was deep (claimCaptureAtSec) beats the one at the end.
            Map<String, Object> live = ClaimQueryProbe.capture(c, batchSize, 64);
            a.put("claimQuery", live);
            if (deepClaim != null) {
                a.put("claimQueryDeep", deepClaim);
            }
            for (Map<String, Object> probe : java.util.Arrays.asList(deepClaim, live)) {
                if (probe == null || a.containsKey("claimPlan")) {
                    continue;
                }
                if (probe.get("analyzePlan") != null) {
                    a.put("claimPlan", probe.get("analyzePlan"));
                    a.put("claimPlanSource", "live /* outbox_claim */ statement from pg_stat_statements, parameters "
                            + "filled from their context" + (probe == deepClaim ? ", captured at backlog depth "
                            + probe.get("pendingAtCapture") : ", at the end of the run"));
                } else if (probe.get("genericPlan") != null) {
                    a.put("claimPlan", probe.get("genericPlan"));
                    a.put("claimPlanSource", "live /* outbox_claim */ statement, EXPLAIN (GENERIC_PLAN) only ("
                            + probe.getOrDefault("analyzeError", probe.get("analyzeNote")) + ")");
                }
            }
            if (!a.containsKey("claimPlan")) {
                a.put("claimPlanSource", "hard-coded copy of the pre-L9 claim query (no /* outbox_claim */ statement found)");
                a.put("claimPlan", plan(c, "explain (analyze, buffers) select e.* from outbox_event e "
                    + "where e.status = 'PENDING' and (e.next_retry_at is null or e.next_retry_at <= localtimestamp) "
                    + "and e.partition_key between 0 and 63 and not exists (select 1 from outbox_event o "
                    + "where o.aggregate_type = e.aggregate_type and o.aggregate_id = e.aggregate_id "
                    + "and o.aggregate_version < e.aggregate_version and o.status in ('PENDING', 'PROCESSING')) "
                    + "order by e.created_at, e.id limit 50 for update"));
            }
            a.put("cleanupPlan", plan(c, "explain (analyze, buffers) select e.id from outbox_event e "
                    + "where e.status = 'PUBLISHED' and e.updated_at < localtimestamp - interval '30 days' limit 500"));
            a.put("tableSizes", Db.query(c, "select relname, n_live_tup, pg_size_pretty(pg_total_relation_size(relid)) "
                    + "as size from pg_stat_user_tables order by pg_total_relation_size(relid) desc"));
        } catch (Exception e) {
            a.put("error", e.toString());
        }
        List<Map<String, Object>> jfr = new ArrayList<>();
        try (var files = Files.list(dir.resolve("jfr"))) {
            files.forEach(f -> jfr.add(Map.of("file", f.getFileName().toString(), "bytes", f.toFile().length())));
        } catch (Exception ignored) {
            // no JFR yet; written on graceful exit
        }
        a.put("jfr", jfr);
        return a;
    }

    private static String plan(Connection c, String sql) throws Exception {
        c.setAutoCommit(false);
        StringBuilder sb = new StringBuilder();
        for (Map<String, Object> row : Db.query(c, sql)) {
            sb.append(row.values().iterator().next()).append('\n');
        }
        c.rollback();
        c.setAutoCommit(true);
        return sb.toString();
    }

    /** H3: every skewed replica's JVM must really see the configured offset, or the run means nothing. */
    private static void checkSkew(Samplers samplers, String faketime) {
        double expected = skewMs(faketime);
        for (ComposeCluster.Replica r : samplers.replicas()) {
            if (!r.name().contains(ComposeCluster.SKEWED_SERVICE)) {
                continue;
            }
            Map<String, Object> node = space.aliwassouf.ledgerdemo.perf.util.Http.getJson(r.url() + "/perf/node",
                    Duration.ofSeconds(3));
            Object offset = node == null ? null : node.get("clockOffsetMs");
            System.out.printf("  -- %s: clock offset against Postgres %s ms (configured skew %s)%n", r.name(), offset, faketime);
            if (offset instanceof Number o && Math.abs(o.doubleValue() - expected) > 2000) {
                throw new IllegalStateException(r.name() + " sees a clock offset of " + o + " ms, expected about "
                        + expected + " ms: perf.clock-skew is not effective on this replica");
            }
        }
    }

    /** "+20s", "-20", "+2m" (SKEW, as perf.clock-skew parses it) to milliseconds. */
    public static double skewMs(String skew) {
        if (skew == null || skew.isBlank()) {
            return 0;
        }
        String s = skew.trim();
        double sign = s.startsWith("-") ? -1 : 1;
        s = s.replaceFirst("^[+-]", "");
        return sign * seconds(Character.isDigit(s.charAt(s.length() - 1)) ? s + "s" : s) * 1000;
    }

    /** Skew panel (L8): each replica's measured clock offset against Postgres over time. */
    static Map<String, Object> skewPanel(List<Map<String, Object>> nodes, long windowStartMs, String faketime,
            Map<String, Object> metrics) {
        Map<String, List<double[]>> series = new TreeMap<>();
        List<Double> skewedOffsets = new ArrayList<>();
        double othersMax = 0;
        synchronized (nodes) {
            for (Map<String, Object> n : nodes) {
                if (!(n.get("clockOffsetMs") instanceof Number o) || !(n.get("t") instanceof Number t)) {
                    continue;
                }
                String name = String.valueOf(n.get("name"));
                series.computeIfAbsent(name, k -> new ArrayList<>()).add(new double[]{(t.longValue() - windowStartMs) / 1000.0,
                        o.doubleValue()});
                if (name.contains(ComposeCluster.SKEWED_SERVICE)) {
                    skewedOffsets.add(o.doubleValue());
                } else {
                    othersMax = Math.max(othersMax, Math.abs(o.doubleValue()));
                }
            }
        }
        if (series.isEmpty()) {
            return null;
        }
        Map<String, Object> panel = new LinkedHashMap<>();
        panel.put("configured", faketime);
        panel.put("series", series);
        metrics.put("clock_offset_others_max_ms", Stats.round(othersMax, 1));
        if (faketime != null && !skewedOffsets.isEmpty()) {
            double measured = Stats.median(skewedOffsets);
            double configured = skewMs(faketime);
            panel.put("measuredMs", Stats.round(measured, 1));
            metrics.put("skew_configured_ms", configured);
            metrics.put("skew_measured_ms", Stats.round(measured, 1));
            metrics.put("skew_error_ms", Stats.round(Math.abs(measured - configured), 1));
        }
        return panel;
    }

    /** Outage panel: the largest heap of any replica per second. */
    static List<double[]> heapSeries(List<Map<String, Object>> nodes, long windowStartMs, Map<String, Object> metrics) {
        TreeMap<Long, Double> bySec = new TreeMap<>();
        synchronized (nodes) {
            for (Map<String, Object> n : nodes) {
                if (n.get("heapUsedMb") instanceof Number h && n.get("t") instanceof Number t) {
                    bySec.merge(t.longValue() / 1000, h.doubleValue(), Math::max);
                }
            }
        }
        List<double[]> series = new ArrayList<>();
        double max = 0;
        for (Map.Entry<Long, Double> e : bySec.entrySet()) {
            series.add(new double[]{e.getKey() - windowStartMs / 1000.0, e.getValue()});
            max = Math.max(max, e.getValue());
        }
        if (!series.isEmpty()) {
            metrics.put("heap_max_mb", max);
        }
        return series;
    }

    /**
     * Outage and recovery (S26): the backlog when the Kafka link came back, and how long it took to
     * fall back to twice its level before the outage (or 100 rows).
     */
    static Map<String, Object> recovery(List<Map<String, Object>> faultLog, List<Map<String, Object>> dbSamples,
            long windowStartMs, Map<String, Object> metrics) {
        Map<String, Object> cut = null;
        synchronized (faultLog) {
            for (Map<String, Object> f : faultLog) {
                if ("cut".equals(f.get("type")) && "kafka".equals(f.get("target")) && f.get("end") instanceof Number) {
                    Map<String, Object> m = new LinkedHashMap<>(f);
                    if (cut == null || ((Number) m.get("end")).longValue() - ((Number) m.get("t")).longValue()
                            > ((Number) cut.get("end")).longValue() - ((Number) cut.get("t")).longValue()) {
                        cut = m;
                    }
                }
            }
        }
        if (cut == null) {
            return null;
        }
        long start = ((Number) cut.get("t")).longValue();
        long end = ((Number) cut.get("end")).longValue();
        List<Double> before = new ArrayList<>();
        double atRestore = Double.NaN;
        double failedAtRestore = Double.NaN;
        long recoveredAt = 0;
        double threshold = Double.NaN;
        synchronized (dbSamples) {
            for (Map<String, Object> s : dbSamples) {
                long t = ((Number) s.get("t")).longValue();
                Map<?, ?> st = (Map<?, ?>) s.getOrDefault("status", Map.of());
                double open = (st.get("PENDING") instanceof Number p ? p.doubleValue() : 0)
                        + (st.get("PROCESSING") instanceof Number p ? p.doubleValue() : 0);
                double failed = st.get("FAILED") instanceof Number f ? f.doubleValue() : 0;
                if (t >= start - 60_000 && t < start) {
                    before.add(open);
                } else if (t <= end) {
                    atRestore = open;
                    failedAtRestore = failed;
                } else if (recoveredAt == 0) {
                    if (Double.isNaN(threshold)) {
                        threshold = Math.max(100, 2 * (before.isEmpty() ? 0 : Stats.median(before)));
                    }
                    if (open <= threshold) {
                        recoveredAt = t;
                    }
                }
            }
        }
        Map<String, Object> r = new LinkedHashMap<>();
        r.put("outageStartSec", (start - windowStartMs) / 1000.0);
        r.put("outageEndSec", (end - windowStartMs) / 1000.0);
        r.put("backlogAtRestore", atRestore);
        r.put("failedAtRestore", failedAtRestore);
        r.put("recoveredAtSec", recoveredAt == 0 ? null : (recoveredAt - windowStartMs) / 1000.0);
        metrics.put("outage_sec", Stats.round((end - start) / 1000.0, 1));
        metrics.put("backlog_at_restore", atRestore);
        metrics.put("failed_at_restore", failedAtRestore);
        metrics.put("recovery_drain_sec", recoveredAt == 0 ? Double.NaN : Stats.round((recoveredAt - end) / 1000.0, 1));
        return r;
    }

    static void requeueMetrics(List<Map<String, Object>> requeues, Map<String, Object> metrics) {
        long requeued = 0;
        long skipped = 0;
        boolean any = false;
        synchronized (requeues) {
            for (Map<String, Object> r : requeues) {
                if (r.get("requeued") instanceof Number n) {
                    requeued += n.longValue();
                    any = true;
                }
                if (r.get("skippedOutOfOrder") instanceof Number n) {
                    skipped += n.longValue();
                }
            }
        }
        if (any || !requeues.isEmpty()) {
            metrics.put("requeued", any ? requeued : Double.NaN);
            metrics.put("skipped_out_of_order", any ? skipped : Double.NaN);
        }
    }

    /** created_at + max-retry-duration + max-interval + visibility + reaper-interval + poll (C7). */
    private static Double retryCeiling(Map<String, String> env) {
        String max = env.get("MAX_RETRY_DURATION");
        if (max == null || max.isBlank()) {
            return null;
        }
        return seconds(max) + seconds(env.get("RETRY_MAX_INTERVAL")) + seconds(env.get("PROCESSING_VISIBILITY_TIMEOUT"))
                + seconds(env.get("REAPER_INTERVAL")) + seconds(env.get("POLL_INTERVAL")) + 5;
    }

    private void poison(InvariantChecker.Input ci) {
        List<Map<String, Object>> all = new ArrayList<>();
        if (sc.chaos != null) {
            all.add(sc.chaos);
        }
        for (Scenario.Fault f : sc.faults) {
            if (f.settings != null) {
                all.add(f.settings);
            }
        }
        Set<String> ids = new HashSet<>();
        for (Map<String, Object> s : all) {
            if (s.get("poisonRate") instanceof Number n) {
                ci.poisonRate = Math.max(ci.poisonRate, n.doubleValue());
            }
            if (s.get("poisonTxIds") instanceof List<?> l) {
                l.forEach(o -> ids.add(String.valueOf(o)));
            }
        }
        ci.poisonTxIds = ids;
    }

    private static Supplier<String> target(boolean direct, Samplers samplers) {
        if (!direct) {
            return () -> "http://localhost:8080";
        }
        AtomicInteger next = new AtomicInteger();
        return () -> {
            List<ComposeCluster.Replica> list = samplers.replicas();
            return list.isEmpty() ? "http://localhost:8080" : list.get(Math.floorMod(next.getAndIncrement(), list.size())).url();
        };
    }

    /** Trace node (container hostname) to replica name, from the /perf/node samples, so the report can name replicas. */
    static Map<String, String> nodeNames(List<Map<String, Object>> samples) {
        Map<String, String> names = new LinkedHashMap<>();
        synchronized (samples) {
            for (Map<String, Object> s : samples) {
                Object node = s.get("node") != null ? s.get("node") : s.get("container");
                if (node != null && s.get("name") != null) {
                    names.putIfAbsent(String.valueOf(node), String.valueOf(s.get("name")));
                }
            }
        }
        return names;
    }

    /** The sampled trace for the report's replay, capped so the page stays light. */
    public static Map<String, Object> animation(List<Map<String, Object>> trace, long windowStartMs, int replicas) {
        Set<String> keep = Set.of("PUBLISH_COMMITTED", "CLAIMED", "HANDLER_START", "DELIVERED", "RECEIVED", "MARK_PUBLISHED",
                "MARK_RETRY", "MARK_FAILED", "REAPED", "MARK_SKIPPED", "DUPLICATE", "GAP", "HANDLER_FAILED",
                "HANDLER_TIMEOUT", "HANDLER_HANG", "PARTITION_CHANGE", "NODE", "FAULT", "CLAIM_BATCH");
        List<Object[]> events = new ArrayList<>();
        Map<String, Integer> nodeIndex = new LinkedHashMap<>();
        long t0 = windowStartMs * 1000;
        int cap = 120_000;
        for (Map<String, Object> e : trace) {
            String ph = String.valueOf(e.get("ph"));
            if (!keep.contains(ph)) {
                continue;
            }
            if (events.size() >= cap) {
                break;
            }
            String node = String.valueOf(e.get("node"));
            int n = nodeIndex.computeIfAbsent(node, k -> nodeIndex.size());
            events.add(new Object[]{(((Number) e.get("t")).longValue() - t0) / 1000.0, ph, n,
                    e.getOrDefault("agg", ""), e.getOrDefault("v", 0), e.getOrDefault("batch", ""),
                    e.getOrDefault("p", ""), e.get("event") != null ? e.get("event") : e.getOrDefault("kind", "")});
        }
        return Map.of("nodes", new ArrayList<>(nodeIndex.keySet()), "events", events, "capped", events.size() >= cap);
    }

    private static long containerToHostUs(Map<String, Object> clocks) {
        Map<?, ?> nodes = (Map<?, ?>) clocks.getOrDefault("nodes", Map.of());
        List<Long> offsets = new ArrayList<>();
        for (Object v : nodes.values()) {
            offsets.add(((Number) ((Map<?, ?>) v).get("offsetUs")).longValue());
        }
        offsets.sort(Long::compare);
        return offsets.isEmpty() ? 0 : offsets.get(offsets.size() / 2);
    }

    private static void summarize(Map<String, Map<String, Object>> invariants, Map<String, Object> metrics) {
        StringBuilder sb = new StringBuilder("  -- invariants:");
        invariants.forEach((id, r) -> sb.append(' ').append(id).append('=').append(r.get("status")));
        System.out.println(sb);
        System.out.printf("  -- delivered %.1f/s, saturated %s/s, e2e p99 %s ms, duplicates %s, wasted attempts %s, "
                        + "gateway errors (502/504) %s%n",
                Stats.num(metrics.get("delivered_rate")), metrics.get("throughput_saturated"),
                metrics.get("e2e_latency_p99_ms"), metrics.get("duplicates"), metrics.get("wasted_attempts"),
                metrics.get("requests_gateway_errors"));
    }

    public static double seconds(String duration) {
        if (duration == null || duration.isBlank()) {
            return 0;
        }
        String d = duration.trim();
        if (d.endsWith("ms")) {
            return Double.parseDouble(d.substring(0, d.length() - 2)) / 1000;
        }
        char unit = d.charAt(d.length() - 1);
        double value = Character.isDigit(unit) ? Double.parseDouble(d) : Double.parseDouble(d.substring(0, d.length() - 1));
        return switch (unit) {
            case 'm' -> value * 60;
            case 'h' -> value * 3600;
            default -> value;
        };
    }

    private static String stepsText(Scenario.Load load) {
        StringBuilder sb = new StringBuilder();
        for (Scenario.Step s : load.steps) {
            sb.append(sb.isEmpty() ? "" : ",").append((int) s.rate);
        }
        return sb.toString();
    }

    private static long num(Object o) {
        return o instanceof Number n ? n.longValue() : 0;
    }

    private static void require(boolean ok, String message) {
        if (!ok) {
            throw new IllegalStateException(message);
        }
    }

    /**
     * The running containers' CPU limits added up, against the Docker VM's CPUs. Limits are caps, not
     * reservations, so going over only matters when everything is busy at once; then containers wait
     * for CPU and the run measures the VM, not the outbox (S19, 13 Dec).
     */
    static Map<String, Object> cpuBudget(Map<String, Map<String, Object>> limits, int vmCpus) {
        double total = 0;
        for (Map<String, Object> l : limits.values()) {
            if (l.get("cpus") instanceof Number c) {
                total += c.doubleValue();
            }
        }
        total = Math.round(total * 100) / 100.0;
        Map<String, Object> budget = new LinkedHashMap<>();
        budget.put("limitsCpus", total);
        budget.put("vmCpus", vmCpus);
        budget.put("overcommitted", vmCpus > 0 && total > vmCpus);
        return budget;
    }
}
