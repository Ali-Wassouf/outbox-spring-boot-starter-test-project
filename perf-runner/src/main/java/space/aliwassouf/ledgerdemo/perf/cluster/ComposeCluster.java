package space.aliwassouf.ledgerdemo.perf.cluster;

import space.aliwassouf.ledgerdemo.perf.util.Http;
import space.aliwassouf.ledgerdemo.perf.util.Json;
import space.aliwassouf.ledgerdemo.perf.util.Sh;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * docker compose control for the lab (project "perflab"): start with a replica count and env,
 * fresh state ({@code down -v}) between repetitions, kill/stop/start of single replicas, and
 * {@code docker stats}.
 */
public class ComposeCluster {

    public static final String PROJECT = "perflab";
    public static final String SERVICE_IMAGE = PROJECT + "-ledger-service";
    /** H3: the replicas with a skewed clock (compose profile "skew", PERF_CLOCK_SKEW). */
    public static final String SKEWED_SERVICE = "ledger-service-skewed";

    public record Replica(String containerId, String name, int port) {
        public String url() {
            return "http://localhost:" + port;
        }
    }

    private final Path root;
    /** Set once per run by the adapter (SUT_MODULE: which ledger-sut-<library> module is ledger-service). */
    private Map<String, String> baseEnv = Map.of();
    private Map<String, String> env = new LinkedHashMap<>();
    private String profile;
    /** How many of the replicas run as ledger-service-skewed (S19). */
    private int skewed;

    public ComposeCluster(Path root) {
        this.root = root;
    }

    private List<String> compose(String... args) {
        List<String> cmd = new ArrayList<>(List.of("docker", "compose", "-p", PROJECT, "-f", "docker-compose.yml"));
        if ("perf".equals(profile)) {
            cmd.addAll(List.of("-f", "docker-compose.perf.yml"));
        }
        if (skewed > 0) {
            cmd.addAll(List.of("--profile", "skew"));
        }
        cmd.addAll(List.of(args));
        return cmd;
    }

    private Sh.Result run(long timeoutSec, String... args) {
        List<String> cmd = compose(args);
        return Sh.run(root.toFile(), env, timeoutSec, cmd);
    }

    public void configure(Map<String, String> environment, String composeProfile) {
        configure(environment, composeProfile, 0);
    }

    /** Variables every compose call gets, under the scenario's own (the adapter's SUT_MODULE). */
    public void baseEnv(Map<String, String> environment) {
        this.baseEnv = Map.copyOf(environment);
        this.env = new LinkedHashMap<>(baseEnv);
        this.env.putAll(env);
    }

    /** @param skewedReplicas how many of the replicas run with a skewed clock (SKEW from env). */
    public void configure(Map<String, String> environment, String composeProfile, int skewedReplicas) {
        this.env = new LinkedHashMap<>(baseEnv);
        this.env.putAll(environment);
        this.profile = composeProfile;
        this.skewed = skewedReplicas;
    }

    public int skewed() {
        return skewed;
    }

    public Map<String, String> env() {
        return env;
    }

    public void build() {
        build(false);
    }

    /** @param withSkewed also build the skewed replicas' image (same Dockerfile as ledger-service). */
    public void build(boolean withSkewed) {
        List<String> cmd = withSkewed
                ? compose("--profile", "skew", "build", "ledger-service", "ledger-consumer", SKEWED_SERVICE)
                : compose("build", "ledger-service", "ledger-consumer");
        if (Sh.inherit(root.toFile(), env, cmd) != 0) {
            throw new IllegalStateException("docker compose build failed");
        }
    }

    /** Logs of containers a hand-made scale-down removed, by container name; written by saveLogs. */
    private final Map<String, String> removedLogs = new java.util.concurrent.ConcurrentHashMap<>();

    /** Writes every container's log (including stopped, killed and scaled-down ones) to {@code dir/logs}. */
    public void saveLogs(java.nio.file.Path dir) {
        try {
            java.nio.file.Files.createDirectories(dir.resolve("logs"));
            for (Map.Entry<String, String> removed : removedLogs.entrySet()) {
                // a later container may reuse the name: the removed one gets its own file
                java.nio.file.Files.writeString(dir.resolve("logs/" + removed.getKey() + "-removed.log"), removed.getValue());
            }
            removedLogs.clear();
            Map<String, String> states;
            try {
                states = containerStates();
            } catch (IllegalStateException e) {
                states = null;
                System.out.println("  !! could not list containers, keeping every streamed log: " + e.getMessage());
            }
            keepLogsOfGoneContainers(dir.resolve("logs"), states == null ? Map.of() : states);
            Sh.Result ps = Sh.run(root.toFile(), null, 60, List.of("docker", "ps", "-a", "--filter",
                    "label=com.docker.compose.project=" + PROJECT, "--format", "{{.Names}}"));
            for (String name : ps.out().split("\\R")) {
                if (name.isBlank()) {
                    continue;
                }
                Sh.Result log = Sh.run(root.toFile(), null, 120, List.of("docker", "logs", "--timestamps", name.trim()));
                java.nio.file.Files.writeString(dir.resolve("logs/" + name.trim() + ".log"), log.out() + log.err());
            }
        } catch (Exception e) {
            System.out.println("  !! could not save container logs: " + e);
        }
    }

    public void down() {
        run(300, "down", "-v", "--remove-orphans", "--timeout", "10");
    }

    /** Graceful stop of everything (JFR files are written on exit), keeping containers for logs. */
    public void stopAll(int timeoutSec) {
        run(300, "stop", "--timeout", String.valueOf(timeoutSec));
    }

    public void up(int replicas, String... services) {
        if (skewed > 0 && services.length == 0) {
            // ledger-service-skewed inherits ledger-service's host port range (Compose 2.19 can't
            // override an inherited ports list). Starting both services in one `up` makes Docker
            // hand out ports from that range concurrently, and two containers can race for the
            // same port. Start the normal replicas first, then add the skewed ones.
            int k = Math.min(skewed, replicas);
            List<String> first = new ArrayList<>(List.of("up", "-d", "--scale", "ledger-service=" + (replicas - k),
                    "--scale", SKEWED_SERVICE + "=0"));
            upWithRetry(first);
            List<String> second = new ArrayList<>(List.of("up", "-d", "--no-recreate"));
            second.addAll(scaleArgs(replicas));
            upWithRetry(second);
            return;
        }
        upWithRetry(upArgs(scaleArgs(replicas), services));
    }

    /**
     * {@code up -d [--scale ...] [services]}. Compose rejects a {@code --scale} for a service the
     * command doesn't start ("unknown service"), so the scale flags go in only when the replicas are
     * started: no services named (the whole stack) or a replica service among them.
     */
    static List<String> upArgs(List<String> scale, String... services) {
        List<String> args = new ArrayList<>(List.of("up", "-d"));
        boolean startsReplicas = services.length == 0
                || List.of(services).contains("ledger-service") || List.of(services).contains(SKEWED_SERVICE);
        if (startsReplicas) {
            args.addAll(scale);
        }
        args.addAll(List.of(services));
        return args;
    }

    /** Brings the replica count back to {@code replicas} and restarts stopped ones, without recreating. */
    public void ensureReplicas(int replicas) {
        for (String id : serviceContainerIds(true)) {
            Sh.run(root.toFile(), null, 60, List.of("docker", "start", id));
        }
        List<String> args = new ArrayList<>(List.of("up", "-d", "--no-recreate"));
        args.addAll(scaleArgs(replicas));
        run(300, args.toArray(String[]::new));
    }

    public void scale(int replicas) {
        scale(replicas, 10);
    }

    /**
     * {@code docker compose up}, retried up to twice on two Docker races that aren't real failures:
     * "No such container" (Compose recreating containers right after a {@code down -v}) and "Ports
     * are not available" (Docker Desktop handing the same port of a service's host port range to
     * two replicas started together, or a port not yet freed by the previous stack). The retry runs
     * the same command, which starts only the containers that failed.
     */
    private Sh.Result upWithRetry(List<String> args, long timeoutSec, boolean failOnError) {
        String[] a = args.toArray(String[]::new);
        Sh.Result r = run(timeoutSec, a);
        for (int attempt = 1; attempt <= 2 && r.code() != 0 && isDockerRace(r.err() + r.out()); attempt++) {
            System.out.println("  -- docker compose up hit a Docker race (" + firstLine(r.err() + r.out()) + "); retry " + attempt);
            sleep(3000);
            r = run(timeoutSec, a);
        }
        return failOnError ? r.orThrow(compose(a)) : r;
    }

    private void upWithRetry(List<String> args) {
        upWithRetry(args, 600, true);
    }

    static boolean isDockerRace(String output) {
        return output.contains("No such container") || output.contains("Ports are not available");
    }

    private static String firstLine(String output) {
        return output.lines().filter(l -> l.contains("No such container") || l.contains("Ports are not available"))
                .findFirst().orElse("").trim();
    }

    /** Scales ledger-service; a scale-down stops the removed containers gracefully (timeoutSec). */
    public void scale(int replicas, int timeoutSec) {
        List<String> args = new ArrayList<>(List.of("up", "-d", "--no-recreate", "--timeout", String.valueOf(timeoutSec)));
        args.addAll(scaleArgs(replicas));
        args.add("ledger-service");
        if (skewed > 0) {
            args.add(SKEWED_SERVICE);
        }
        upWithRetry(args, 300 + timeoutSec, false);
    }

    /** {@code replicas} in total, of which {@code skewed} as ledger-service-skewed. */
    private List<String> scaleArgs(int replicas) {
        int k = Math.min(skewed, replicas);
        List<String> args = new ArrayList<>(List.of("--scale", "ledger-service=" + (replicas - k)));
        if (skewed > 0) {
            args.addAll(List.of("--scale", SKEWED_SERVICE + "=" + k));
        }
        return args;
    }

    /** ledger-service containers, plus the skewed ones when the skew profile is on. */
    public List<String> serviceContainerIds(boolean includeStopped) {
        List<String> ids = new ArrayList<>(containerIds("ledger-service", includeStopped));
        if (skewed > 0) {
            ids.addAll(containerIds(SKEWED_SERVICE, includeStopped));
        }
        return ids;
    }

    public List<String> containerIds(String service, boolean includeStopped) {
        Sh.Result r = includeStopped ? run(60, "ps", "-a", "-q", service) : run(60, "ps", "-q", service);
        List<String> ids = new ArrayList<>();
        for (String line : r.out().split("\n")) {
            if (!line.isBlank()) {
                ids.add(line.trim());
            }
        }
        return ids;
    }

    /**
     * The running replicas with a published port, from one {@code docker ps} per service. S25, 19 Dec:
     * this used to take two {@code docker} calls per replica, and a replica whose call timed out on an
     * overloaded machine silently dropped out of the list, so a scale step logged running replicas as
     * removed. Now a failed call is retried, and if it keeps failing this throws: callers keep the list
     * they had rather than a partial one.
     */
    public List<Replica> replicas() {
        List<Replica> replicas = new ArrayList<>();
        for (String service : replicaServices()) {
            String out = dockerPs(List.of("--filter", "status=running", "--filter", "label=com.docker.compose.service=" + service,
                    "--format", "{{.ID}}\t{{.Names}}\t{{.Ports}}"));
            replicas.addAll(parseReplicas(out));
        }
        return replicas;
    }

    /** Parses {@code docker ps --format "{{.ID}}\t{{.Names}}\t{{.Ports}}"}; rows without a published 8080 are skipped. */
    static List<Replica> parseReplicas(String psOutput) {
        java.util.regex.Pattern hostPort = java.util.regex.Pattern.compile("0\\.0\\.0\\.0:(\\d+)->8080/tcp");
        List<Replica> replicas = new ArrayList<>();
        for (String line : psOutput.split("\\R")) {
            String[] columns = line.split("\t");
            if (columns.length < 3) {
                continue;
            }
            java.util.regex.Matcher m = hostPort.matcher(columns[2]);
            if (m.find()) {
                String id = columns[0].trim();
                replicas.add(new Replica(id.substring(0, Math.min(12, id.length())), columns[1].trim(),
                        Integer.parseInt(m.group(1))));
            }
        }
        return replicas;
    }

    /**
     * Every container of the project, running or not, as short id to state ({@code running},
     * {@code exited}, ...). A container that is gone is absent. Throws if Docker doesn't answer.
     */
    public Map<String, String> containerStates() {
        String out = dockerPs(List.of("-a", "--format", "{{.ID}}\t{{.State}}"));
        Map<String, String> states = new HashMap<>();
        for (String line : out.split("\\R")) {
            String[] columns = line.split("\t");
            if (columns.length == 2) {
                states.put(columns[0].trim(), columns[1].trim());
            }
        }
        return states;
    }

    private List<String> replicaServices() {
        return skewed > 0 ? List.of("ledger-service", SKEWED_SERVICE) : List.of("ledger-service");
    }

    /** {@code docker ps} on this project's containers, retried twice; throws when it keeps failing. */
    private String dockerPs(List<String> args) {
        List<String> command = new ArrayList<>(List.of("docker", "ps",
                "--filter", "label=com.docker.compose.project=" + PROJECT));
        command.addAll(args);
        Sh.Result r = null;
        for (int attempt = 0; attempt < 3; attempt++) {
            r = Sh.run(root.toFile(), null, 30, command);
            if (r.ok()) {
                return r.out();
            }
            if (Thread.currentThread().isInterrupted()) {
                break;
            }
            sleep(1000);
        }
        throw new IllegalStateException("docker ps failed 3 times: " + firstLine(r.err() + r.out()));
    }

    // ---- logs of containers that go away -------------------------------------------------------

    /** Where {@link #followLogs} streams to; set per repetition. */
    private volatile java.nio.file.Path logStreamDir;
    /** Short container id to its {@code docker logs -f} process and the file it writes. */
    private final Map<String, Map.Entry<Process, java.nio.file.Path>> logStreams = new java.util.concurrent.ConcurrentHashMap<>();
    /** Containers whose log was kept when the harness removed them itself (stopAndRemove, recreate). */
    private final java.util.Set<String> removedWithLog = java.util.concurrent.ConcurrentHashMap.newKeySet();

    /** Streams the logs of every replica seen from now on into {@code dir/logs/stream}, until saveLogs. */
    public void streamLogsTo(java.nio.file.Path dir) {
        logStreamDir = dir.resolve("logs").resolve("stream");
    }

    /**
     * Starts {@code docker logs -f} for each of {@code replicas} not yet followed, so a replica that
     * disappears during the run (Compose scaling down, a crash and removal) still leaves its log.
     * S25, 19 Dec: two replicas vanished mid-run and their logs were lost.
     */
    public void followLogs(List<Replica> replicas) {
        java.nio.file.Path dir = logStreamDir;
        if (dir == null) {
            return;
        }
        for (Replica r : replicas) {
            logStreams.computeIfAbsent(r.containerId(), id -> {
                try {
                    java.nio.file.Files.createDirectories(dir);
                    java.nio.file.Path file = dir.resolve(r.name() + "-" + id + ".log");
                    Process p = new ProcessBuilder("docker", "logs", "-f", "--timestamps", id)
                            .directory(root.toFile()).redirectErrorStream(true)
                            .redirectOutput(file.toFile()).start();
                    return Map.entry(p, file);
                } catch (java.io.IOException e) {
                    System.out.println("  !! could not follow the log of " + r.name() + ": " + e);
                    return null;
                }
            });
        }
    }

    /**
     * Stops the log streams. A stream whose container is gone, and whose log the harness didn't keep
     * itself, becomes {@code logs/<name>-<id>-gone.log}; the rest are deleted (saveLogs writes the
     * full log of every container that still exists).
     */
    private void keepLogsOfGoneContainers(java.nio.file.Path logs, Map<String, String> states) throws java.io.IOException {
        for (Map.Entry<String, Map.Entry<Process, java.nio.file.Path>> e : logStreams.entrySet()) {
            Process p = e.getValue().getKey();
            p.destroy();
            try {
                p.waitFor(5, java.util.concurrent.TimeUnit.SECONDS);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
            }
            java.nio.file.Path file = e.getValue().getValue();
            if (!states.containsKey(e.getKey()) && !removedWithLog.contains(e.getKey())) {
                String name = file.getFileName().toString().replaceFirst("\\.log$", "");
                java.nio.file.Files.move(file, logs.resolve(name + "-gone.log"),
                        java.nio.file.StandardCopyOption.REPLACE_EXISTING);
                System.out.println("  -- kept the log of " + name + ", which was removed during the run");
            } else {
                java.nio.file.Files.deleteIfExists(file);
            }
        }
        logStreams.clear();
        removedWithLog.clear();
        java.nio.file.Path streamDir = logStreamDir;
        if (streamDir != null) {
            try (var left = java.nio.file.Files.list(streamDir)) {
                if (left.findAny().isEmpty()) {
                    java.nio.file.Files.deleteIfExists(streamDir);
                }
            } catch (java.nio.file.NoSuchFileException ignored) {
                // nothing was streamed
            }
        }
        logStreamDir = null;
    }

    public void kill(String containerId) {
        Sh.run(root.toFile(), null, 60, List.of("docker", "kill", containerId));
    }

    public void stop(String containerId, int timeoutSec) {
        Sh.run(root.toFile(), null, timeoutSec + 30L, List.of("docker", "stop", "-t", String.valueOf(timeoutSec), containerId));
    }

    public boolean hasSkewedReplicas() {
        return skewed > 0;
    }

    /**
     * A scale-down done by hand: stops these replicas gracefully, all at once, then removes them.
     * Returns the time each one's SIGTERM was sent (epoch ms, keyed by container id). {@code
     * docker compose up --scale} stops removed containers only after it has inspected the whole
     * project, seconds after the command started, so its start time is no stop time to measure
     * the release (C19) from.
     */
    public Map<String, Long> stopAndRemove(List<Replica> victims, int timeoutSec) {
        Map<String, Long> sentAt = new java.util.concurrent.ConcurrentHashMap<>();
        List<Thread> threads = new ArrayList<>();
        for (Replica r : victims) {
            threads.add(Thread.ofVirtual().start(() -> {
                sentAt.put(r.containerId(), System.currentTimeMillis());
                stop(r.containerId(), timeoutSec);
            }));
        }
        for (Thread t : threads) {
            try {
                t.join();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        for (Replica r : victims) {
            // keep the log: saveLogs only sees containers that still exist
            Sh.Result log = Sh.run(root.toFile(), null, 120, List.of("docker", "logs", "--timestamps", r.containerId()));
            removedLogs.put(r.name(), log.out() + log.err());
            removedWithLog.add(r.containerId());
            Sh.run(root.toFile(), null, 60, List.of("docker", "rm", "-f", r.containerId()));
        }
        return sentAt;
    }

    /** The replicas Compose itself would remove when scaling down to {@code replicas}: the highest-numbered. */
    public static List<Replica> scaleDownVictims(List<Replica> running, int replicas) {
        List<Replica> sorted = new ArrayList<>(running);
        sorted.sort(java.util.Comparator.comparingInt((Replica r) -> replicaNumber(r.name())).reversed());
        return sorted.subList(0, Math.max(0, sorted.size() - replicas));
    }

    static int replicaNumber(String name) {
        java.util.regex.Matcher m = java.util.regex.Pattern.compile("-(\\d+)$").matcher(name);
        return m.find() ? Integer.parseInt(m.group(1)) : 0;
    }

    public void start(String containerId) {
        Sh.run(root.toFile(), null, 60, List.of("docker", "start", containerId));
    }

    /** Waits for nginx, the consumer and {@code replicas} responsive /perf/node endpoints. */
    public boolean waitReady(int replicas, boolean needConsumer, Duration timeout) {
        return waitReady(replicas, needConsumer, timeout, false);
    }

    /** How long a booted replica may stay unreachable from the host before it is recreated. */
    static final long UNREACHABLE_GRACE_MS = 45_000;

    /** At most this many replicas are recreated in one wait; past that the wait just times out. */
    static final int MAX_RECREATES = 2;

    /**
     * Waits until the consumer, {@code replicas} replicas (their /perf/node, over their host port)
     * and nginx answer. With {@code recreateUnreachable}, a replica that has booted (its log says
     * "Started") but whose host port still does not answer {@link #UNREACHABLE_GRACE_MS} later is
     * removed and created again, so it gets a new port. S19, 13 Dec: Docker Desktop never forwarded
     * the skewed replica's port (from the range it shares with ledger-service) to the Mac. The
     * replica ran and nginx reached it inside Docker, but the run waited 5 min and failed. Only for
     * a fresh start: during a fault a recreated container would change what the scenario measures.
     */
    public boolean waitReady(int replicas, boolean needConsumer, Duration timeout, boolean recreateUnreachable) {
        Map<String, Long> bootedSilentSince = new HashMap<>();
        int recreated = 0;
        long deadline = System.nanoTime() + timeout.toNanos();
        String lastState = "never checked";
        while (System.nanoTime() < deadline) {
            if (Thread.currentThread().isInterrupted()) {
                // restore() stopping the faults: don't spin until the deadline (sleep returns at once)
                lastState = "interrupted";
                break;
            }
            boolean consumerOk = !needConsumer
                    || Http.getText("http://localhost:8081/actuator/health", Duration.ofSeconds(2)) != null;
            int ready = 0;
            List<String> silent = new ArrayList<>();
            List<Replica> found;
            try {
                found = replicas > 0 ? replicas() : List.of();
            } catch (IllegalStateException e) {
                found = List.of(); // Docker didn't answer: not ready this round
            }
            for (Replica r : found) {
                if (Http.getJson(r.url() + "/perf/node", Duration.ofSeconds(2)) != null) {
                    ready++;
                    bootedSilentSince.remove(r.containerId());
                } else {
                    silent.add(r.name() + " (" + r.url() + ")");
                    if (recreateUnreachable && recreated < MAX_RECREATES && hasBooted(r)) {
                        long since = bootedSilentSince.computeIfAbsent(r.containerId(), k -> System.currentTimeMillis());
                        if (System.currentTimeMillis() - since > UNREACHABLE_GRACE_MS) {
                            System.out.printf("  !! %s booted but its host port %d has not answered for %ds: "
                                    + "recreating it for a new port%n", r.name(), r.port(), UNREACHABLE_GRACE_MS / 1000);
                            recreate(r, replicas);
                            bootedSilentSince.remove(r.containerId());
                            recreated++;
                        }
                    }
                }
            }
            boolean nginxOk = replicas == 0
                    || Http.getText("http://localhost:8080/actuator/health", Duration.ofSeconds(2)) != null;
            if (consumerOk && ready >= replicas && nginxOk) {
                return true;
            }
            lastState = "consumer " + (consumerOk ? "ok" : "not answering on :8081")
                    + "; replicas answering /perf/node " + ready + " of " + replicas + " (" + found.size()
                    + " found by docker" + (silent.isEmpty() ? "" : ", silent: " + silent) + ")"
                    + "; nginx " + (nginxOk ? "ok" : "not answering on :8080");
            sleep(1000);
        }
        // Say what was missing: "stack did not become ready" alone left S19's first variant unexplained.
        if (recreated > 0) {
            lastState += "; " + recreated + " replica(s) recreated for an unreachable port";
        }
        System.out.println("  !! not ready" + (lastState.equals("interrupted") ? "" : " after " + timeout.toMinutes() + " min")
                + ": " + lastState);
        return false;
    }

    /** True once the replica's Spring application has started (its log says so). */
    private boolean hasBooted(Replica r) {
        Sh.Result log = Sh.run(root.toFile(), null, 30, List.of("docker", "logs", r.containerId()));
        return (log.out() + log.err()).contains("Started LedgerServiceApplication");
    }

    /** Removes one replica (keeping its log) and lets Compose create a new one, with a new host port. */
    private void recreate(Replica r, int replicas) {
        Sh.Result log = Sh.run(root.toFile(), null, 120, List.of("docker", "logs", "--timestamps", r.containerId()));
        removedLogs.put(r.name(), log.out() + log.err());
        removedWithLog.add(r.containerId());
        Sh.run(root.toFile(), null, 60, List.of("docker", "rm", "-f", r.containerId()));
        List<String> args = new ArrayList<>(List.of("up", "-d", "--no-recreate"));
        args.addAll(scaleArgs(replicas));
        upWithRetry(args);
    }

    /** One {@code docker stats} snapshot: container name to CPU percent and memory MiB. */
    public List<Map<String, Object>> stats() {
        Sh.Result r = Sh.run(root.toFile(), null, 30, List.of("docker", "stats", "--no-stream", "--format", "{{json .}}"));
        List<Map<String, Object>> list = new ArrayList<>();
        for (String line : r.out().split("\n")) {
            if (line.isBlank()) {
                continue;
            }
            Map<String, Object> raw = Json.parseMap(line);
            String name = String.valueOf(raw.get("Name"));
            if (!name.startsWith(PROJECT)) {
                continue;
            }
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("name", name);
            m.put("cpu", parsePercent(String.valueOf(raw.get("CPUPerc"))));
            m.put("memMb", parseMem(String.valueOf(raw.get("MemUsage"))));
            list.add(m);
        }
        return list;
    }

    /** Container limits from docker inspect: name to {cpus, memMb}. */
    public Map<String, Map<String, Object>> limits() {
        Map<String, Map<String, Object>> limits = new LinkedHashMap<>();
        Sh.Result ids = run(60, "ps", "-q");
        for (String id : ids.out().split("\n")) {
            if (id.isBlank()) {
                continue;
            }
            Sh.Result r = Sh.run(root.toFile(), null, 30, List.of("docker", "inspect", "-f",
                    "{{.Name}} {{.HostConfig.NanoCpus}} {{.HostConfig.Memory}} {{.Config.Image}}", id.trim()));
            String[] parts = r.out().trim().split(" ");
            if (parts.length >= 4) {
                limits.put(parts[0].replaceFirst("^/", ""), Map.of(
                        "cpus", Long.parseLong(parts[1]) / 1e9,
                        "memMb", Long.parseLong(parts[2]) / (1024 * 1024),
                        "image", parts[3]));
            }
        }
        return limits;
    }

    static double parsePercent(String s) {
        try {
            return Double.parseDouble(s.replace("%", "").trim());
        } catch (NumberFormatException e) {
            return 0;
        }
    }

    static double parseMem(String s) {
        String used = s.split("/")[0].trim();
        try {
            double factor = used.endsWith("GiB") ? 1024 : used.endsWith("KiB") ? 1.0 / 1024 : used.endsWith("MiB") ? 1 : 1.0 / (1024 * 1024);
            return Double.parseDouble(used.replaceAll("[A-Za-z]", "")) * factor;
        } catch (NumberFormatException e) {
            return 0;
        }
    }

    public static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
