package space.aliwassouf.ledgerdemo.embedded;

import org.HdrHistogram.Histogram;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.io.support.PathMatchingResourcePatternResolver;
import org.springframework.core.io.Resource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import space.aliwassouf.ledgerdemo.perf.ComposeScenarioRun;
import space.aliwassouf.ledgerdemo.perf.analysis.AuditChecks;
import space.aliwassouf.ledgerdemo.perf.analysis.DbSnapshot;
import space.aliwassouf.ledgerdemo.perf.sample.Db;
import space.aliwassouf.ledgerdemo.perf.load.KeyDistribution;
import space.aliwassouf.ledgerdemo.perf.scenario.Scenario;
import space.aliwassouf.ledgerdemo.perf.trace.TraceCollector;
import space.aliwassouf.ledgerdemo.perf.util.Stats;
import space.aliwassouf.outbox.core.partition.RelayInstanceRegistrar;
import space.aliwassouf.outbox.core.publisher.OutboxEventPublisher;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/** One embedded repetition: Postgres in a container, N relay contexts, load, faults, checks. */
final class EmbeddedRun {

    static final String AGGREGATE_TYPE = "Account";

    record Publish(String txId, String agg, long intendedUs, long commitUs, boolean ok) {
    }

    record Row(String id, String agg, long version, String status, int attempts, String txId) {
    }

    /** The skewed-clock override (L8 API): a class name, so this file compiles without it. */
    static final String SKEWED_CLOCK_CONFIGURATION = "space.aliwassouf.ledgerdemo.embedded.SkewedClockConfiguration";
    /** The H1 audit migration, shared with the compose suite. */
    static final String AUDIT_MIGRATION = "ledger-sut-aliwassouf/src/main/resources/db/migration/perf/V100__perf_outbox_audit.sql";

    private final Scenario sc;
    private final Scenario.Variant variant;
    private final Path root;
    private final Path out;
    private final Map<String, String> env = new LinkedHashMap<>();
    private final List<ConfigurableApplicationContext> contexts = new ArrayList<>();
    private final List<Map<String, Object>> faultLog = new ArrayList<>();
    private PostgreSQLContainer<?> pg;

    EmbeddedRun(Scenario scenario, Scenario.Variant variant, Path out, Path root) {
        this.sc = scenario;
        this.variant = variant;
        this.out = out;
        this.root = root;
        env.putAll(Map.of("BATCH_SIZE", "50", "POLL_INTERVAL", "1s", "ORDERING", "PER_AGGREGATE",
                "PROCESSING_VISIBILITY_TIMEOUT", "5m", "HANDLER_TIMEOUT", "8s", "REAPER_INTERVAL", "1m",
                "RETRY_MAX_ATTEMPTS", "5", "RETRY_INITIAL_INTERVAL", "1s", "RETRY_MAX_INTERVAL", "5m"));
        env.putAll(scenario.topology.env);
        if (variant != null) {
            env.putAll(variant.env);
            if (variant.replicas != null) {
                scenario.topology.replicas = variant.replicas;
            }
        }
    }

    /** How many instances (the first ones) run with a skewed clock (S19). */
    private int skewedInstances() {
        return env.containsKey("SKEW") ? Math.max(1, sc.topology.skewed) : 0;
    }

    Map<String, Object> run() throws Exception {
        pg = new PostgreSQLContainer<>("postgres:16.4").withCommand("postgres", "-c", "max_connections=200",
                "-c", "fsync=off", "-c", "synchronous_commit=off");
        pg.start();
        try {
            createSchema();
            if (sc.audit) {
                createAudit();
            }
            int n = sc.topology.replicas;
            for (int i = 0; i < n; i++) {
                contexts.add(startInstance(i));
            }
            Chaos.apply(sc.chaos);
            Thread.sleep(3000);
            List<UUID> accounts = new ArrayList<>();
            SplittableRandom seedRandom = new SplittableRandom(sc.load.seed);
            for (int i = 0; i < sc.load.accounts; i++) {
                accounts.add(new UUID(seedRandom.nextLong(), seedRandom.nextLong()));
            }
            KeyDistribution keys = new KeyDistribution(accounts, sc.load.distribution);
            long windowStartMs = System.currentTimeMillis();
            Thread faults = Thread.ofPlatform().daemon().start(() -> faults(windowStartMs));
            System.out.printf("  [E] %d instance(s), %.0fs at %.0f req/s, %s%n", n, sc.load.totalSeconds(),
                    sc.load.rate, env);
            List<Publish> publishes = load(keys);
            long windowEndMs = System.currentTimeMillis();
            faults.interrupt();
            Chaos.apply(sc.chaos == null ? null : withoutHangs(sc.chaos));
            long drainEndMs = drain(windowEndMs);
            Thread.sleep(2000);
            List<Row> rows = rows();
            for (int i = contexts.size() - 1; i >= 0; i--) {
                contexts.get(i).close();
            }
            DbSnapshot audit = new DbSnapshot();
            if (sc.audit) {
                try (Connection c = connect()) {
                    audit.dbMinusHostMs = Db.clockOffsetUs(c)[0] / 1000;
                    DbSnapshot.loadAudit(c, audit);
                }
            }
            TraceCollector.Merged trace = TraceCollector.collect(out, 0, out.resolve("trace.ndjson.gz"));
            return analyse(publishes, rows, trace, windowStartMs, windowEndMs, drainEndMs, audit);
        } finally {
            for (ConfigurableApplicationContext c : contexts) {
                if (c.isActive()) {
                    c.close();
                }
            }
            pg.stop();
        }
    }

    // ------------------------------------------------------------------ setup

    private void createSchema() throws Exception {
        PathMatchingResourcePatternResolver resolver = new PathMatchingResourcePatternResolver();
        try (Connection c = connect(); Statement st = c.createStatement()) {
            for (Resource r : resolver.getResources("classpath*:space/aliwassouf/outbox/ddl/postgresql/*.sql")) {
                String sql = new String(r.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
                for (String stmt : sql.replaceAll("(?m)^\\s*--.*$", "").split(";")) {
                    if (!stmt.isBlank()) {
                        st.execute(stmt);
                    }
                }
            }
        }
    }

    private void createAudit() throws Exception {
        Path file = root.resolve(AUDIT_MIGRATION);
        String sql = Files.readString(file, StandardCharsets.UTF_8);
        try (Connection c = connect(); Statement st = c.createStatement()) {
            st.execute(sql); // one simple-query batch: the driver keeps the $$ function body intact
        }
    }

    private ConfigurableApplicationContext startInstance(int i) {
        String node = "embedded-" + i;
        Map<String, Object> p = new LinkedHashMap<>();
        p.put("spring.datasource.url", pg.getJdbcUrl());
        p.put("spring.datasource.username", pg.getUsername());
        p.put("spring.datasource.password", pg.getPassword());
        p.put("spring.datasource.hikari.maximum-pool-size", "6");
        p.put("spring.jpa.hibernate.ddl-auto", "none");
        p.put("outbox.relay.enabled", "true");
        p.put("outbox.relay.partitioning.enabled", "true");
        p.put("outbox.relay.partition-count", "64");
        p.put("outbox.relay.poll-interval", env.get("POLL_INTERVAL"));
        p.put("outbox.relay.batch-size", env.get("BATCH_SIZE"));
        p.put("outbox.relay.ordering", env.get("ORDERING"));
        p.put("outbox.relay.processing-visibility-timeout", env.get("PROCESSING_VISIBILITY_TIMEOUT"));
        p.put("outbox.relay.handler-timeout", env.get("HANDLER_TIMEOUT"));
        p.put("outbox.relay.reaper-interval", env.get("REAPER_INTERVAL"));
        p.put("outbox.relay.instance-heartbeat-interval", "2s");
        p.put("outbox.relay.instance-heartbeat-timeout", "6s");
        p.put("outbox.relay.partition-refresh-interval", "3s");
        p.put("outbox.retry.max-attempts", env.get("RETRY_MAX_ATTEMPTS"));
        p.put("outbox.retry.initial-interval", env.get("RETRY_INITIAL_INTERVAL"));
        p.put("outbox.retry.max-interval", env.get("RETRY_MAX_INTERVAL"));
        if (env.get("MAX_RETRY_DURATION") != null) {
            p.put("outbox.retry.max-retry-duration", env.get("MAX_RETRY_DURATION"));
        }
        if (env.get("SHUTDOWN_GRACE_PERIOD") != null) {
            p.put("outbox.relay.shutdown-grace-period", env.get("SHUTDOWN_GRACE_PERIOD"));
        }
        if (env.get("CLOCK_SOURCE") != null) {
            p.put("outbox.clock.source", env.get("CLOCK_SOURCE"));
        }
        boolean skewed = i < skewedInstances();
        if (skewed) {
            p.put("perf.skew-ms", String.valueOf((long) ComposeScenarioRun.skewMs(env.get("SKEW"))));
        }
        p.put("perf.node", node);
        p.put("perf.trace.enabled", "true");
        p.put("perf.trace.dir", out.toString());
        p.put("perf.trace.sample-percent", "100");
        p.put("spring.application.name", node);
        List<Class<?>> sources = new ArrayList<>(List.of(EmbeddedApp.class));
        if (skewed) {
            try {
                sources.add(Class.forName(SKEWED_CLOCK_CONFIGURATION));
            } catch (ClassNotFoundException e) {
                throw new IllegalStateException("S19 needs " + SKEWED_CLOCK_CONFIGURATION, e);
            }
            System.out.printf("  [E] %s runs with its clock %s off (outbox.clock.source=%s)%n", node, env.get("SKEW"),
                    env.getOrDefault("CLOCK_SOURCE", "DATABASE"));
        }
        return new SpringApplicationBuilder(sources.toArray(Class<?>[]::new)).web(WebApplicationType.NONE).properties(p)
                .registerShutdownHook(false).run();
    }

    private Connection connect() throws Exception {
        return DriverManager.getConnection(pg.getJdbcUrl(), pg.getUsername(), pg.getPassword());
    }

    private static Map<String, Object> withoutHangs(Map<String, Object> chaos) {
        Map<String, Object> m = new HashMap<>(chaos);
        m.remove("hangRate");
        return m;
    }

    // ------------------------------------------------------------------ load and faults

    /** Open model: each request has an intended time; latency counts from it, not from the send. */
    private List<Publish> load(KeyDistribution keys) throws InterruptedException {
        List<Publish> records = java.util.Collections.synchronizedList(new ArrayList<>());
        Semaphore inFlight = new Semaphore(sc.load.maxInFlight);
        AtomicInteger next = new AtomicInteger();
        SplittableRandom random = new SplittableRandom(sc.load.seed + 1);
        double total = sc.load.totalSeconds();
        long startUs = Broker.nowUs();
        double t = 0;
        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            while (t < total) {
                double rate = Math.max(0.1, sc.load.rateAt(t));
                t += -Math.log(1 - random.nextDouble()) / rate;
                long intended = startUs + (long) (t * 1e6);
                long wait = intended - Broker.nowUs();
                if (wait > 0) {
                    TimeUnit.MICROSECONDS.sleep(wait);
                }
                UUID account = keys.pick(random);
                ConfigurableApplicationContext ctx = contexts.get(Math.floorMod(next.getAndIncrement(), contexts.size()));
                if (!inFlight.tryAcquire()) {
                    records.add(new Publish(null, account.toString(), intended, Broker.nowUs(), false));
                    continue;
                }
                pool.submit(() -> {
                    String txId = UUID.randomUUID().toString();
                    boolean ok = false;
                    try {
                        OutboxEventPublisher publisher = ctx.getBean(OutboxEventPublisher.class);
                        new TransactionTemplate(ctx.getBean(PlatformTransactionManager.class)).executeWithoutResult(s ->
                                publisher.publish(AGGREGATE_TYPE, account.toString(), EmbeddedHandler.EVENT_TYPE,
                                        new Payload(txId, account.toString(), 100), Map.of("business_tx_id", txId)));
                        ok = true;
                    } catch (Exception e) {
                        // counted as a failed request
                    } finally {
                        records.add(new Publish(txId, account.toString(), intended, Broker.nowUs(), ok));
                        inFlight.release();
                    }
                });
            }
        }
        return new ArrayList<>(records);
    }

    private void faults(long windowStartMs) {
        try {
            for (Scenario.Fault f : sc.faults) {
                long at = windowStartMs + (long) (f.at * 1000);
                Thread.sleep(Math.max(0, at - System.currentTimeMillis()));
                Map<String, Object> log = new LinkedHashMap<>();
                log.put("t", System.currentTimeMillis());
                log.put("type", f.type);
                log.put("target", "all");
                if ("chaos".equals(f.type)) {
                    log.put("detail", String.valueOf(f.settings));
                    Chaos.apply(f.settings);
                    faultLog.add(log);
                    if (f.durationSec > 0) {
                        Thread.sleep((long) (f.durationSec * 1000));
                        Chaos.apply(sc.chaos);
                        log.put("end", System.currentTimeMillis());
                    }
                } else if ("stop".equals(f.type) && contexts.size() > 1) {
                    int victim = 1 + (int) (Math.random() * (contexts.size() - 1));
                    log.put("target", "embedded-" + victim);
                    log.put("instance", contexts.get(victim).getBean(RelayInstanceRegistrar.class).instanceId());
                    faultLog.add(log);
                    contexts.get(victim).close();
                    Thread.sleep((long) (f.restartAfter * 1000));
                    contexts.set(victim, startInstance(victim));
                    log.put("end", System.currentTimeMillis());
                } else {
                    log.put("detail", "not supported in perf-embedded");
                    faultLog.add(log);
                }
            }
        } catch (InterruptedException ignored) {
            // window over
        }
    }

    private long drain(long windowEndMs) throws Exception {
        long deadline = windowEndMs + (long) (sc.drainTimeoutSec * 1000);
        int quiet = 0;
        while (System.currentTimeMillis() < deadline) {
            Thread.sleep(1000);
            long open;
            try (Connection c = connect(); Statement st = c.createStatement();
                 ResultSet rs = st.executeQuery("select count(*) from outbox_event where status in ('PENDING','PROCESSING')")) {
                rs.next();
                open = rs.getLong(1);
            }
            boolean running = Broker.ATTEMPTS.stream().anyMatch(a -> "RUNNING".equals(a.outcome));
            if (open == 0 && !running) {
                if (++quiet >= 3) {
                    return System.currentTimeMillis();
                }
            } else {
                quiet = 0;
            }
        }
        System.out.println("  [E] drain timeout");
        return System.currentTimeMillis();
    }

    private List<Row> rows() throws Exception {
        List<Row> rows = new ArrayList<>();
        try (Connection c = connect(); Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("select id, aggregate_id, aggregate_version, status, attempts, "
                     + "payload::json->>'txId' from outbox_event")) {
            while (rs.next()) {
                rows.add(new Row(rs.getString(1), rs.getString(2), rs.getLong(3), rs.getString(4), rs.getInt(5),
                        rs.getString(6)));
            }
        }
        return rows;
    }

    // ------------------------------------------------------------------ checks and metrics

    private Map<String, Object> analyse(List<Publish> publishes, List<Row> rows, TraceCollector.Merged trace,
            long windowStartMs, long windowEndMs, long drainEndMs, DbSnapshot audit) {
        long timeoutUs = (long) (ComposeScenarioRun.seconds(env.get("HANDLER_TIMEOUT")) * 1e6);
        boolean ordered = !"NONE".equals(env.get("ORDERING"));
        List<Broker.Attempt> attempts = new ArrayList<>(Broker.ATTEMPTS);
        List<Broker.Delivery> deliveries = new ArrayList<>(Broker.DELIVERIES);
        deliveries.sort((a, b) -> Long.compare(a.tUs(), b.tUs()));
        Map<String, List<Broker.Delivery>> byEvent = new HashMap<>();
        for (Broker.Delivery d : deliveries) {
            byEvent.computeIfAbsent(d.eventId(), k -> new ArrayList<>()).add(d);
        }
        Map<String, List<Broker.Attempt>> attemptsByEvent = new HashMap<>();
        Map<String, List<Broker.Attempt>> attemptsByAgg = new HashMap<>();
        for (Broker.Attempt a : attempts) {
            attemptsByEvent.computeIfAbsent(a.eventId, k -> new ArrayList<>()).add(a);
            attemptsByAgg.computeIfAbsent(a.agg, k -> new ArrayList<>()).add(a);
        }
        Map<String, Row> rowByTx = new HashMap<>();
        Map<String, Map<Long, Row>> rowsByAgg = new HashMap<>();
        for (Row r : rows) {
            rowByTx.put(r.txId(), r);
            rowsByAgg.computeIfAbsent(r.agg(), k -> new HashMap<>()).put(r.version(), r);
        }
        Map<String, Integer> reaped = new HashMap<>();
        Map<String, Integer> skipped = new HashMap<>();
        List<Double> claimDur = new ArrayList<>();
        for (Map<String, Object> e : trace.entries()) {
            String ph = String.valueOf(e.get("ph"));
            if (ph.equals("REAPED")) {
                reaped.merge(String.valueOf(e.get("id")), 1, Integer::sum);
            } else if (ph.equals("MARK_SKIPPED") && List.of("retry", "failed").contains(String.valueOf(e.get("stage")))) {
                skipped.merge(String.valueOf(e.get("id")), 1, Integer::sum);
            } else if (ph.equals("CLAIM_BATCH") && e.get("dur") instanceof Number d) {
                claimDur.add(d.doubleValue() / 1e6);
            }
        }

        Map<String, Map<String, Object>> inv = new LinkedHashMap<>();
        // C1: every committed publish ends PUBLISHED and delivered, or FAILED (dead-lettered)
        Check c1 = new Check("C1", "No lost events");
        int failedRows = 0;
        int deadLetteredPoison = 0;
        for (Publish p : publishes) {
            if (!p.ok()) {
                continue;
            }
            Row r = rowByTx.get(p.txId());
            if (r == null) {
                c1.fail("committed transaction has no outbox row " + p.txId(), p.commitUs(), p.agg(), null);
            } else if (r.status().equals("FAILED")) {
                failedRows++;
                if (Chaos.poisoned(p.txId(), poisonRate())) {
                    deadLetteredPoison++;
                }
            } else if (!r.status().equals("PUBLISHED")) {
                c1.fail("still " + r.status() + " after the drain", p.commitUs(), r.agg(), r.version());
            } else if (!byEvent.containsKey(r.id())) {
                c1.fail("PUBLISHED but never delivered", p.commitUs(), r.agg(), r.version());
            }
        }
        c1.count("failedRows", failedRows).count("poisonDeadLettered", deadLetteredPoison);
        inv.put("C1", c1.result());

        // C3: per aggregate, first arrivals in version order; a skipped version must be FAILED
        Check c3 = new Check("C3", "Per-aggregate order");
        if (ordered) {
            Map<String, Long> last = new HashMap<>();
            java.util.Set<String> seen = new java.util.HashSet<>();
            for (Broker.Delivery d : deliveries) {
                if (!seen.add(d.eventId())) {
                    continue;
                }
                long prev = last.getOrDefault(d.agg(), 0L);
                if (d.version() < prev) {
                    c3.fail("v" + d.version() + " arrived after v" + prev, d.tUs(), d.agg(), d.version());
                } else {
                    for (long v = prev + 1; v < d.version(); v++) {
                        Row skippedRow = rowsByAgg.getOrDefault(d.agg(), Map.of()).get(v);
                        if (prev > 0 && (skippedRow == null || !skippedRow.status().equals("FAILED"))) {
                            c3.fail("gap: v" + v + " not delivered before v" + d.version() + " and not FAILED", d.tUs(),
                                    d.agg(), v);
                        }
                    }
                    last.put(d.agg(), d.version());
                }
            }
        } else {
            c3.skip("ORDERING=NONE");
        }
        inv.put("C3", c3.result());

        // C4: no two handler runs of the same aggregate overlap (same event when unordered)
        Check c4 = new Check("C4", "No concurrent handler runs per aggregate");
        int documented = 0;
        Map<String, List<Broker.Attempt>> groups = ordered ? attemptsByAgg : attemptsByEvent;
        for (List<Broker.Attempt> list : groups.values()) {
            list.sort((a, b) -> Long.compare(a.startUs, b.startUs));
            long maxEnd = 0;
            Broker.Attempt holder = null;
            for (Broker.Attempt a : list) {
                if (holder != null && a.startUs < maxEnd) {
                    if (holder.ignoresInterrupt || holder.endUs - holder.startUs > timeoutUs) {
                        documented++;
                    } else {
                        c4.fail("v" + a.version + " started " + (maxEnd - a.startUs) / 1000 + " ms before v" + holder.version
                                + " (" + holder.node + ") returned", a.startUs, a.agg, a.version);
                    }
                }
                long end = a.endUs == 0 ? Long.MAX_VALUE : a.endUs;
                if (end > maxEnd) {
                    maxEnd = end;
                    holder = a;
                }
            }
        }
        c4.count("documentedOverlaps", documented).note("documented exception: a handler that ignores interrupts keeps "
                + "running after its timeout, and the next run may start");
        inv.put("C4", c4.result());

        // C5: no delivery after its run's handler timeout, except from handlers that ignore interrupts
        Check c5 = new Check("C5", "No send outlives its handler run");
        int late = 0;
        Map<String, Broker.Attempt> attemptByStart = new HashMap<>();
        for (Broker.Attempt a : attempts) {
            attemptByStart.put(a.eventId + "@" + a.startUs, a);
        }
        for (Broker.Delivery d : deliveries) {
            if (!d.late()) {
                continue;
            }
            Broker.Attempt a = attemptByStart.get(d.eventId() + "@" + d.attemptStartUs());
            if (a != null && a.ignoresInterrupt) {
                late++;
            } else {
                c5.fail("delivered " + (d.tUs() - d.attemptStartUs()) / 1000 + " ms after the run started (timeout "
                        + timeoutUs / 1000 + " ms)", d.tUs(), d.agg(), d.version());
            }
        }
        c5.count("documentedLateSends", late);
        inv.put("C5", c5.result());

        // C6: attempts counts only real failures (timeouts, errors) and reaped claims
        Check c6 = new Check("C6", "No wasted attempts");
        long wasted = 0;
        for (Row r : rows) {
            List<Broker.Attempt> list = attemptsByEvent.getOrDefault(r.id(), List.of());
            long failures = list.stream().filter(a -> !"DELIVERED".equals(a.outcome) || a.endUs - a.startUs > timeoutUs).count();
            long allowed = failures - skipped.getOrDefault(r.id(), 0) + reaped.getOrDefault(r.id(), 0);
            if (r.attempts() > allowed) {
                wasted += r.attempts() - allowed;
                c6.fail("attempts=" + r.attempts() + " but " + failures + " failed runs, " + reaped.getOrDefault(r.id(), 0)
                        + " reaped", list.isEmpty() ? 0 : list.get(0).startUs, r.agg(), r.version());
            }
        }
        c6.count("wastedAttempts", wasted);
        inv.put("C6", c6.result());
        for (String id : List.of("C2", "C7", "C8", "C9", "C10", "C11")) {
            inv.put(id, new Check(id, "compose only").skip("checked in the compose suite").result());
        }
        // C12, C15, C19, C21: the same audit checks as the compose suite, on this run's trail
        if (audit.auditEnabled) {
            AuditChecks.Params ap = new AuditChecks.Params();
            ap.visibilitySec = ComposeScenarioRun.seconds(env.get("PROCESSING_VISIBILITY_TIMEOUT"));
            ap.retryInitialSec = ComposeScenarioRun.seconds(env.get("RETRY_INITIAL_INTERVAL"));
            ap.retryMaxSec = ComposeScenarioRun.seconds(env.get("RETRY_MAX_INTERVAL"));
            ap.releaseBoundSec = ComposeScenarioRun.seconds(env.getOrDefault("SHUTDOWN_GRACE_PERIOD", "5s"))
                    + ComposeScenarioRun.seconds(env.get("POLL_INTERVAL")) + 5;
            ap.dbMinusHostMs = audit.dbMinusHostMs;
            ap.faults = faultLog;
            AuditChecks checks = new AuditChecks(audit.audit, ap);
            inv.put("C12", checks.c12());
            inv.put("C15", checks.c15());
            inv.put("C19", checks.c19());
            inv.put("C21", checks.c21());
        } else {
            for (String id : List.of("C12", "C15", "C19", "C21")) {
                inv.put(id, AuditChecks.skip(id, "audit trigger off in this scenario (audit: false)"));
            }
        }
        for (Map.Entry<String, Map<String, Object>> e : inv.entrySet()) {
            if (!sc.invariants.contains(e.getKey()) && !"SKIP".equals(e.getValue().get("status"))) {
                e.getValue().put("status", "SKIP");
                e.getValue().put("note", "not checked by this scenario");
            }
        }

        // metrics
        long windowStartUs = windowStartMs * 1000;
        long warmupUs = windowStartUs + (long) (sc.warmupSec * 1e6);
        Map<String, Long> firstDelivery = new HashMap<>();
        for (Broker.Delivery d : deliveries) {
            firstDelivery.putIfAbsent(d.txId(), d.tUs());
        }
        Histogram e2e = Stats.histogram();
        Histogram handler = Stats.histogram();
        int seconds = (int) Math.ceil((drainEndMs - windowStartMs) / 1000.0) + 1;
        long[] sent = new long[seconds];
        long[] committed = new long[seconds];
        long[] delivered = new long[seconds];
        long[] failed = new long[seconds];
        Map<Integer, Histogram> windows = new java.util.TreeMap<>();
        for (Publish p : publishes) {
            bump(sent, p.intendedUs(), windowStartUs);
            if (!p.ok()) {
                bump(failed, p.commitUs(), windowStartUs);
                continue;
            }
            bump(committed, p.commitUs(), windowStartUs);
            Long t = firstDelivery.get(p.txId());
            if (t != null) {
                bump(delivered, t, windowStartUs);
                if (p.intendedUs() >= warmupUs) {
                    Stats.record(e2e, t - p.intendedUs());
                }
                windows.computeIfAbsent((int) ((p.intendedUs() - windowStartUs) / 10_000_000), k -> Stats.histogram())
                        .recordValue(Math.max(0, t - p.intendedUs()));
            }
        }
        for (Broker.Attempt a : attempts) {
            if ("DELIVERED".equals(a.outcome) && a.startUs >= warmupUs) {
                Stats.record(handler, a.endUs - a.startUs);
            }
        }
        double windowSec = (windowEndMs - windowStartMs) / 1000.0 - sc.warmupSec;
        long committedInWindow = publishes.stream().filter(p -> p.ok() && p.commitUs() >= warmupUs
                && p.commitUs() <= windowEndMs * 1000).count();
        long deliveredInWindow = firstDelivery.values().stream().filter(t -> t >= warmupUs && t <= windowEndMs * 1000).count();
        int replicas = contexts.size();
        long totalDeliveries = deliveries.size();
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("requests_total", publishes.size());
        m.put("requests_ok", publishes.stream().filter(Publish::ok).count());
        m.put("request_rate", Stats.round(publishes.size() / Math.max(1, sc.load.totalSeconds()), 2));
        m.put("committed_rate", Stats.round(committedInWindow / Math.max(1, windowSec), 2));
        m.put("delivered_rate", Stats.round(deliveredInWindow / Math.max(1, windowSec), 2));
        // Not "throughput_per_replica": compose reports that only while a backlog exists (saturated).
        m.put("delivered_rate_per_replica", Stats.round(deliveredInWindow / Math.max(1, windowSec) / replicas, 2));
        Map<String, Object> e2eP = Stats.percentilesMs(e2e);
        m.put("e2e_latency_p50_ms", e2eP.get("p50"));
        m.put("e2e_latency_p99_ms", e2eP.get("p99"));
        m.put("e2e_latency_p999_ms", e2eP.get("p999"));
        m.put("e2e_latency_max_ms", e2eP.get("max"));
        m.put("deliveries", totalDeliveries);
        m.put("duplicates", totalDeliveries - byEvent.size());
        m.put("failed_rows", failedRows);
        m.put("reaped", reaped.values().stream().mapToInt(Integer::intValue).sum());
        m.put("mark_skipped", skipped.values().stream().mapToInt(Integer::intValue).sum());
        m.put("wasted_attempts", wasted);
        m.put("handler_runs", attempts.size());
        m.put("hangs", attempts.stream().filter(a -> a.hang).count());
        m.put("documented_overlaps", documented);
        m.put("documented_late_sends", late);
        m.put("trace_drops", trace.drops());

        Map<String, Object> handlerP = Stats.percentilesMs(handler);
        double batch = Double.parseDouble(env.get("BATCH_SIZE"));
        double poll = ComposeScenarioRun.seconds(env.get("POLL_INTERVAL"));
        double hMean = handlerP.get("mean") instanceof Number x ? x.doubleValue() / 1000 : 0.003;
        double claim = claimDur.isEmpty() ? 0 : Stats.median(claimDur);
        double writes = 0.0015;
        double cycle = claim + batch * (hMean + writes) + poll;
        Map<String, Object> model = new LinkedHashMap<>();
        model.put("batch", batch);
        model.put("poll_interval", poll);
        model.put("poll_interval_ms", poll * 1000);
        model.put("handler_latency_mean", Stats.round(hMean, 6));
        double hP99 = handlerP.get("p99") instanceof Number x ? x.doubleValue() : 0;
        model.put("handler_latency_p99", hP99 / 1000);
        model.put("handler_latency_p99_ms", hP99);
        model.put("completion_writes", batch * writes);
        model.put("claim_p50", Stats.round(claim, 6));
        model.put("cycle", Stats.round(cycle, 4));
        model.put("replicas", replicas);
        model.put("predicted_replica_rate", Stats.round(batch / cycle, 2));
        model.put("predicted_account_rate", Stats.round(1 / cycle, 3));

        List<double[]> e2eWindows = new ArrayList<>();
        windows.forEach((w, h) -> e2eWindows.add(new double[]{w * 10.0, h.getValueAtPercentile(50) / 1000.0,
                h.getValueAtPercentile(90) / 1000.0, h.getValueAtPercentile(99) / 1000.0, h.getMaxValue() / 1000.0}));
        Map<String, Object> latency = new LinkedHashMap<>();
        latency.put("e2e", e2eP);
        latency.put("e2eCurve", Stats.curveMs(e2e));
        latency.put("e2eWindows", e2eWindows);
        Map<String, Object> stages = new LinkedHashMap<>();
        stages.put("handler", handlerP);

        Map<String, Object> r = new LinkedHashMap<>();
        r.put("mode", "E");
        r.put("replicas", replicas);
        r.put("env", env);
        r.put("windowStartMs", windowStartMs);
        r.put("windowEndMs", windowEndMs);
        r.put("drainEndMs", drainEndMs);
        r.put("invariants", inv);
        r.put("metrics", m);
        r.put("model", model);
        r.put("latency", latency);
        r.put("stages", stages);
        r.put("throughput", Map.of("sent", Arrays.stream(sent).boxed().toList(), "committed",
                Arrays.stream(committed).boxed().toList(), "delivered", Arrays.stream(delivered).boxed().toList(),
                "failed", Arrays.stream(failed).boxed().toList()));
        r.put("faults", faultLog);
        r.put("audit", Map.of("enabled", audit.auditEnabled, "rows", audit.audit.size()));
        if (env.containsKey("SKEW")) {
            Map<String, Object> skew = new LinkedHashMap<>();
            skew.put("configured", env.get("SKEW"));
            skew.put("clockSource", env.getOrDefault("CLOCK_SOURCE", "DATABASE"));
            skew.put("instances", skewedInstances());
            skew.put("how", "java.time.Clock.offset under the OutboxClock bean of the first instance(s)");
            r.put("skew", skew);
            m.put("skew_configured_ms", ComposeScenarioRun.skewMs(env.get("SKEW")));
        }
        r.put("trace", Map.of("entries", trace.entries().size(), "drops", trace.drops(), "parseErrors", trace.parseErrors()));
        r.put("animation", ComposeScenarioRun.animation(trace.entries(), windowStartMs, replicas));
        StringBuilder sb = new StringBuilder("  [E] invariants:");
        inv.forEach((id, x) -> sb.append(' ').append(id).append('=').append(x.get("status")));
        System.out.println(sb);
        System.out.printf("  [E] delivered %.1f/s, e2e p99 %s ms, duplicates %s, wasted %d, overlaps %d documented%n",
                Stats.num(m.get("delivered_rate")), m.get("e2e_latency_p99_ms"), m.get("duplicates"), wasted, documented);
        return r;
    }

    private double poisonRate() {
        return sc.chaos != null && sc.chaos.get("poisonRate") instanceof Number n ? n.doubleValue() : 0;
    }

    private static void bump(long[] series, long tUs, long startUs) {
        int i = (int) ((tUs - startUs) / 1_000_000);
        if (i >= 0 && i < series.length) {
            series[i]++;
        }
    }

    /** Builds one invariant result in the runner's format. */
    static final class Check {
        private final Map<String, Object> r = new LinkedHashMap<>();
        private final List<Map<String, Object>> offenders = new ArrayList<>();
        private final Map<String, Object> counts = new LinkedHashMap<>();
        private int violations;
        private String status = "PASS";

        Check(String id, String name) {
            r.put("id", id);
            r.put("name", name);
        }

        Check fail(String msg, long tUs, String agg, Long v) {
            violations++;
            status = "FAIL";
            if (offenders.size() < 20) {
                Map<String, Object> o = new LinkedHashMap<>();
                o.put("msg", msg);
                o.put("t", tUs);
                o.put("agg", agg);
                o.put("v", v);
                offenders.add(o);
            }
            return this;
        }

        Check count(String key, long value) {
            counts.put(key, value);
            return this;
        }

        Check note(String note) {
            r.put("note", note);
            return this;
        }

        Check skip(String why) {
            status = "SKIP";
            r.put("detail", why);
            return this;
        }

        Map<String, Object> result() {
            r.put("status", status);
            r.put("violations", violations);
            r.putIfAbsent("detail", violations == 0 ? "no violations" : violations + " violations");
            r.put("counts", counts);
            r.put("offenders", offenders);
            return r;
        }
    }

}
