package space.aliwassouf.ledgerdemo.perf.fault;

import space.aliwassouf.ledgerdemo.perf.cluster.ComposeCluster;
import space.aliwassouf.ledgerdemo.perf.cluster.Toxiproxy;
import space.aliwassouf.ledgerdemo.perf.sample.Db;
import space.aliwassouf.ledgerdemo.perf.sample.Samplers;
import space.aliwassouf.ledgerdemo.perf.scenario.Scenario;
import space.aliwassouf.ledgerdemo.perf.util.Http;

import java.sql.Connection;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * Executes the scenario's fault timeline (finding T14) relative to the start of the load window,
 * and logs every fault with its start and end, for the report's fault bands and the animation.
 *
 * <table>
 *   <tr><td>kill</td><td>{@code docker kill} a replica (target: processing = one that holds PROCESSING rows)</td></tr>
 *   <tr><td>stop</td><td>{@code docker stop -t N} (graceful); rolling = every replica in turn</td></tr>
 *   <tr><td>churn</td><td>kill and restart replicas in a loop (new instance id each time)</td></tr>
 *   <tr><td>chaos</td><td>{@code POST /perf/chaos} on every replica, reverted after durationSec</td></tr>
 *   <tr><td>toxic</td><td>Toxiproxy latency on the postgres or kafka link</td></tr>
 *   <tr><td>cut</td><td>Toxiproxy disables the link for durationSec</td></tr>
 *   <tr><td>age-rows</td><td>backdate PUBLISHED/FAILED rows so cleanup must delete them (C10)</td></tr>
 *   <tr><td>scale</td><td>{@code docker compose up --scale} to the next count of {@code sequence}; a scale-down
 *       stops the removed replicas gracefully and logs their instance ids (C19)</td></tr>
 *   <tr><td>requeue</td><td>{@code POST /perf/requeue-failed} on one replica (OutboxAdministration, L11); the
 *       requeued and skipped counts go into the log and {@link #requeues}</td></tr>
 * </table>
 * Graceful stops log the stopped replica's relay instance id, so C19 can find the rows it held.
 */
public class FaultInjector implements AutoCloseable {

    public final List<Map<String, Object>> log = Collections.synchronizedList(new ArrayList<>());
    /** Rows backdated by age-rows: id, btx and status, so C1 can account for their deletion. */
    public final List<Map<String, Object>> agedRows = Collections.synchronizedList(new ArrayList<>());
    /** Responses of the requeue faults: {t, requeued, skippedOutOfOrder, ...}. */
    public final List<Map<String, Object>> requeues = Collections.synchronizedList(new ArrayList<>());

    private final ComposeCluster cluster;
    private final Samplers samplers;
    private final Scenario scenario;
    private final Random random;
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
    private volatile boolean running = true;
    private long windowStartMs;
    private double windowSec;
    private int stopCursor;
    private int scaleCursor;
    /** Rolling restarts still going: the load window stays open until each has stopped every replica once. */
    private final java.util.concurrent.atomic.AtomicInteger rollingInProgress = new java.util.concurrent.atomic.AtomicInteger();

    public FaultInjector(ComposeCluster cluster, Samplers samplers, Scenario scenario) {
        this.cluster = cluster;
        this.samplers = samplers;
        this.scenario = scenario;
        this.random = new Random(scenario.load.seed + 7);
    }

    public void start(long windowStartMs, double windowSec) {
        this.windowStartMs = windowStartMs;
        this.windowSec = windowSec;
        for (Scenario.Fault fault : scenario.faults) {
            if (isRolling(fault)) {
                rollingInProgress.incrementAndGet();
                executor.submit(() -> runRolling(fault));
            } else {
                executor.submit(() -> runFault(fault));
            }
        }
    }

    /** True while a rolling restart hasn't yet stopped every replica once. */
    public boolean rollingRestartInProgress() {
        return rollingInProgress.get() > 0;
    }

    public static boolean isRolling(Scenario.Fault f) {
        return "stop".equals(f.type) && f.rolling;
    }

    /**
     * A rolling restart is one full round: every replica stopped once, in name order, the next only
     * when the previous one serves again (killOrStop waits for that). The first stop is at {@code at};
     * the next ones follow {@code every} apart, or later if a replica was slow to come back. The round
     * isn't cut short by the load window: the window stays open until it ends (see
     * {@link #rollingRestartInProgress()}), so a slow machine still gets every stop it asked for.
     */
    private void runRolling(Scenario.Fault f) {
        try {
            samplers.refreshReplicas();
            int planned = samplers.replicas().size();
            double t = f.at;
            for (int i = 0; i < planned && running; i++) {
                sleepUntil(windowStartMs + (long) (t * 1000));
                if (!running) {
                    return;
                }
                try {
                    fire(f);
                } catch (Exception e) {
                    record(f.type, "error", e.toString(), 0);
                }
                // the next stop keeps its spacing, but never sooner than a few seconds after this one is back
                double done = (System.currentTimeMillis() - windowStartMs) / 1000.0;
                t = Math.max(t + f.every, done + Math.min(f.every, 5));
            }
        } finally {
            rollingInProgress.decrementAndGet();
        }
    }

    private void runFault(Scenario.Fault f) {
        double t = f.at;
        while (running && t < windowSec) {
            sleepUntil(windowStartMs + (long) (t * 1000));
            if (!running) {
                return;
            }
            try {
                fire(f);
            } catch (Exception e) {
                record(f.type, "error", e.toString(), 0);
            }
            if (f.every <= 0) {
                return;
            }
            t += f.every;
        }
    }

    private void fire(Scenario.Fault f) throws Exception {
        switch (f.type) {
            case "kill" -> killOrStop(f, false);
            case "stop" -> killOrStop(f, true);
            case "churn" -> killOrStop(f, false);
            case "chaos" -> {
                long id = record("chaos", "all", String.valueOf(f.settings), f.durationSec);
                applyChaos(f.settings);
                if (f.durationSec > 0) {
                    ComposeCluster.sleep((long) (f.durationSec * 1000));
                    applyChaos(scenario.chaos);
                    end(id);
                }
            }
            case "toxic" -> {
                long id = record("toxic", f.proxy, "+" + f.latencyMs + "ms", f.durationSec);
                Toxiproxy.addLatency(f.proxy, "lat", f.latencyMs);
                ComposeCluster.sleep((long) (f.durationSec * 1000));
                Toxiproxy.removeToxic(f.proxy, "lat");
                end(id);
            }
            case "cut" -> {
                long id = record("cut", f.proxy, "link down", f.durationSec);
                Toxiproxy.setEnabled(f.proxy, false);
                ComposeCluster.sleep((long) (f.durationSec * 1000));
                Toxiproxy.setEnabled(f.proxy, true);
                end(id);
            }
            case "age-rows" -> ageRows(Math.max(1, f.count));
            case "scale" -> scaleTo(f);
            case "requeue" -> requeue(f);
            default -> record(f.type, "unknown", "unsupported fault type", 0);
        }
    }

    private void killOrStop(Scenario.Fault f, boolean graceful) {
        samplers.refreshReplicas();
        List<ComposeCluster.Replica> replicas = new ArrayList<>(samplers.replicas());
        if (replicas.isEmpty()) {
            return;
        }
        ComposeCluster.Replica target;
        if (graceful && f.rolling) {
            replicas.sort((a, b) -> a.name().compareTo(b.name()));
            target = replicas.get(stopCursor++ % replicas.size());
        } else if ("processing".equals(f.target)) {
            target = replicaHoldingProcessingRows(replicas);
        } else {
            target = replicas.get(random.nextInt(replicas.size()));
        }
        String type = graceful ? "stop" : "kill";
        long id = record(type, target.name(), graceful ? "docker stop -t " + f.timeoutSec : "docker kill",
                f.restartAfter);
        annotate(id, "container", target.containerId());
        annotate(id, "instance", samplers.instanceByContainer.get(target.containerId()));
        if (graceful) {
            cluster.stop(target.containerId(), f.timeoutSec);
        } else {
            cluster.kill(target.containerId());
        }
        ComposeCluster.sleep((long) (f.restartAfter * 1000));
        cluster.start(target.containerId());
        if (graceful && f.rolling) {
            // A rolling restart stops the next replica only once this one serves again. On a slow
            // machine a JVM can take a minute to boot; without the wait, the schedule stops every
            // replica at once and the run measures an outage instead of a rolling restart.
            boolean ready = cluster.waitReady(replicas.size(), false, java.time.Duration.ofMinutes(6));
            annotate(id, "readyAfterRestart", ready);
        }
        end(id);
        samplers.refreshReplicas();
    }

    private void scaleTo(Scenario.Fault f) {
        if (scaleCursor >= f.sequence.size()) {
            return;
        }
        int n = f.sequence.get(scaleCursor++);
        samplers.refreshReplicas();
        List<ComposeCluster.Replica> before = new ArrayList<>(samplers.replicas());
        Map<String, String> instances = new LinkedHashMap<>(samplers.instanceByContainer);
        long id = record("scale", "ledger-service", before.size() + " -> " + n + " replicas", 1);
        annotate(id, "from", before.size());
        annotate(id, "to", n);
        Map<String, Long> stoppedAt = Map.of();
        if (n < before.size() && !cluster.hasSkewedReplicas()) {
            stoppedAt = cluster.stopAndRemove(ComposeCluster.scaleDownVictims(before, n), f.timeoutSec);
        } else {
            cluster.scale(n, f.timeoutSec);
        }
        if (n > before.size()) {
            cluster.waitReady(n, false, Duration.ofMinutes(3));
        }
        samplers.refreshReplicas();
        List<String> after = samplers.replicas().stream().map(ComposeCluster.Replica::containerId).toList();
        List<Map<String, Object>> removed = new ArrayList<>();
        for (ComposeCluster.Replica r : before) {
            if (!after.contains(r.containerId())) {
                Map<String, Object> m = new LinkedHashMap<>();
                m.put("name", r.name());
                m.put("container", r.containerId());
                m.put("instance", instances.get(r.containerId()));
                Long sentAt = stoppedAt.get(r.containerId());
                if (sentAt != null) {
                    m.put("t", sentAt); // when this container's SIGTERM was sent
                }
                removed.add(m);
            }
        }
        annotate(id, "removed", removed);
        if (n > before.size()) {
            applyChaos(scenario.chaos);
        }
        end(id);
    }

    private void requeue(Scenario.Fault f) {
        samplers.refreshReplicas();
        List<ComposeCluster.Replica> replicas = samplers.replicas();
        if (replicas.isEmpty()) {
            record("requeue", "none", "no replica running", 0);
            return;
        }
        ComposeCluster.Replica target = replicas.get(0);
        Map<String, Object> body = new LinkedHashMap<>();
        if (f.orderSafeOnly != null) {
            body.put("orderSafeOnly", f.orderSafeOnly);
        }
        if (f.eventType != null) {
            body.put("eventType", f.eventType);
        }
        long t = System.currentTimeMillis();
        Map<String, Object> response = Http.postJson(target.url() + "/perf/requeue-failed", body, Duration.ofMinutes(10));
        Map<String, Object> entry = new LinkedHashMap<>();
        entry.put("t", t);
        entry.put("end", System.currentTimeMillis());
        entry.put("target", target.name());
        entry.put("request", body);
        if (response == null) {
            entry.put("error", "POST /perf/requeue-failed failed (endpoint missing or library without OutboxAdministration?)");
        } else {
            entry.putAll(response);
        }
        requeues.add(entry);
        long id = record("requeue", target.name(), response == null ? "failed" : "requeued " + response.get("requeued")
                + ", skipped out of order " + response.get("skippedOutOfOrder"), 0);
        annotate(id, "result", entry);
    }

    private ComposeCluster.Replica replicaHoldingProcessingRows(List<ComposeCluster.Replica> replicas) {
        try (Connection c = Db.connect(Db.LEDGER)) {
            for (Map<String, Object> row : Db.query(c, "select locked_by, count(*) as n from outbox_event "
                    + "where status = 'PROCESSING' group by locked_by order by n desc")) {
                String instance = String.valueOf(row.get("locked_by"));
                for (ComposeCluster.Replica r : replicas) {
                    if (instance.equals(samplers.instanceByContainer.get(r.containerId()))) {
                        return r;
                    }
                }
            }
        } catch (Exception ignored) {
            // fall back to a random replica
        }
        return replicas.get(random.nextInt(replicas.size()));
    }

    private void ageRows(int count) throws Exception {
        try (Connection c = Db.connect(Db.LEDGER)) {
            List<Map<String, Object>> rows = Db.query(c, "select id, headers, status from outbox_event "
                    + "where status in ('PUBLISHED', 'FAILED') order by random() limit " + count);
            List<String> ids = new ArrayList<>();
            for (Map<String, Object> row : rows) {
                ids.add("'" + row.get("id") + "'");
                agedRows.add(row);
            }
            if (!ids.isEmpty()) {
                Db.exec(c, "update outbox_event set updated_at = updated_at - interval '400 days' where id in ("
                        + String.join(",", ids) + ")");
            }
            record("age-rows", "outbox_event", ids.size() + " rows backdated 400 days", 0);
        }
    }

    /**
     * Posts the chaos settings to every replica and returns the ones that did not take them (name and
     * HTTP status). The status used to be ignored: from 13 Dec it is checked, because every replica
     * rejected partial settings with 400 for weeks and the runs silently went without chaos.
     */
    public List<String> applyChaos(Map<String, Object> settings) {
        Map<String, Object> body = settings == null ? Map.of() : settings;
        List<String> rejected = new ArrayList<>();
        for (ComposeCluster.Replica r : samplers.replicas()) {
            int status = Http.send("POST", r.url() + "/perf/chaos", body, Duration.ofSeconds(5));
            if (status < 200 || status >= 300) {
                rejected.add(r.name() + " (HTTP " + status + ")");
            }
        }
        if (!rejected.isEmpty()) {
            System.out.println("  !! chaos settings " + body + " not taken by " + rejected);
        }
        return rejected;
    }

    /** After the window: links back up, chaos back to the scenario's base, every replica running. */
    public void restore(int replicas) {
        running = false;
        executor.shutdownNow();
        try {
            executor.awaitTermination(60, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        Toxiproxy.reset();
        cluster.ensureReplicas(replicas);
        cluster.waitReady(replicas, true, Duration.ofMinutes(3));
        samplers.refreshReplicas();
        applyChaos(scenario.chaos);
        synchronized (log) {
            for (Map<String, Object> entry : log) {
                entry.putIfAbsent("end", System.currentTimeMillis());
            }
        }
    }

    private long record(String type, String target, String detail, double durationSec) {
        Map<String, Object> entry = new LinkedHashMap<>();
        long id = UUID.randomUUID().getMostSignificantBits();
        entry.put("id", id);
        entry.put("t", System.currentTimeMillis());
        entry.put("type", type);
        entry.put("target", target);
        entry.put("detail", detail);
        if (durationSec <= 0 && !type.equals("kill") && !type.equals("stop")) {
            entry.put("end", entry.get("t"));
        }
        log.add(entry);
        System.out.printf("    fault %-8s %-28s %s%n", type, target, detail);
        return id;
    }

    private void annotate(long id, String key, Object value) {
        synchronized (log) {
            for (Map<String, Object> entry : log) {
                if (Long.valueOf(id).equals(entry.get("id"))) {
                    entry.put(key, value);
                }
            }
        }
    }

    private void end(long id) {
        synchronized (log) {
            for (Map<String, Object> entry : log) {
                if (Long.valueOf(id).equals(entry.get("id"))) {
                    entry.put("end", System.currentTimeMillis());
                }
            }
        }
    }

    private void sleepUntil(long epochMs) {
        long wait = epochMs - System.currentTimeMillis();
        while (running && wait > 0) {
            ComposeCluster.sleep(Math.min(wait, 500));
            wait = epochMs - System.currentTimeMillis();
        }
    }

    @Override
    public void close() {
        running = false;
        executor.shutdownNow();
    }
}
