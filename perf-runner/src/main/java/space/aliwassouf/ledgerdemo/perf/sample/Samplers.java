package space.aliwassouf.ledgerdemo.perf.sample;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import space.aliwassouf.ledgerdemo.perf.adapter.MetricNames;
import space.aliwassouf.ledgerdemo.perf.adapter.OutboxAdapter;
import space.aliwassouf.ledgerdemo.perf.adapter.OutboxAdapters;
import space.aliwassouf.ledgerdemo.perf.cluster.ComposeCluster;
import space.aliwassouf.ledgerdemo.perf.load.LoadGenerator;
import space.aliwassouf.ledgerdemo.perf.util.Http;

import java.lang.management.ManagementFactory;
import java.sql.Connection;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Background sampling during a run (findings T10, T11, T16): Postgres (status counts, oldest
 * PENDING age, commits/rollbacks/deadlocks, locks, wait events, and the adapter's own samples such
 * as relay_instance), Kafka consumer lag, each replica's /perf/node (every 500ms) and Prometheus
 * metrics, docker stats, host CPU, and the host-to-Postgres clock offset. Outbox tables and metric
 * names come from the {@link OutboxAdapter}; metrics are stored under the canonical names.
 */
public class Samplers implements AutoCloseable {

    public final List<Map<String, Object>> db = Collections.synchronizedList(new ArrayList<>());
    public final List<Map<String, Object>> kafka = Collections.synchronizedList(new ArrayList<>());
    public final List<Map<String, Object>> nodes = Collections.synchronizedList(new ArrayList<>());
    public final List<Map<String, Object>> prom = Collections.synchronizedList(new ArrayList<>());
    public final List<Map<String, Object>> docker = Collections.synchronizedList(new ArrayList<>());
    public final List<Map<String, Object>> host = Collections.synchronizedList(new ArrayList<>());
    public final List<long[]> hostClock = Collections.synchronizedList(new ArrayList<>());
    /** Latest container id to relay instance id, from /perf/node. */
    public final Map<String, String> instanceByContainer = new ConcurrentHashMap<>();

    private final ComposeCluster cluster;
    private final OutboxAdapter adapter;
    private final String retryOverdueSql;
    /** Library metric name to canonical name (see MetricNames), and the library's own pool name. */
    private final Map<String, String> canonical;
    private final String outboxPool;
    private final List<Thread> threads = new ArrayList<>();
    private volatile boolean running = true;
    private volatile List<ComposeCluster.Replica> replicas = List.of();

    /**
     * @param overdueBound when set (C7), also counts rows still PENDING/PROCESSING after this many
     *                     seconds since created_at
     */
    public Samplers(ComposeCluster cluster, Double overdueBound) {
        this(cluster, OutboxAdapters.defaultAdapter(), overdueBound);
    }

    public Samplers(ComposeCluster cluster, OutboxAdapter adapter, Double overdueBound) {
        this.cluster = cluster;
        this.adapter = adapter;
        this.retryOverdueSql = overdueBound == null ? null
                : adapter.retryOverdueQuery(overdueBound.longValue()).orElse(null);
        this.canonical = canonicalNames(adapter.metrics());
        this.outboxPool = adapter.metrics().pool();
    }

    static Map<String, String> canonicalNames(MetricNames names) {
        Map<String, String> m = new HashMap<>();
        for (String c : WANTED) {
            String lib = names.libraryName(c);
            if (lib != null) {
                m.put(lib, c);
            }
        }
        return m;
    }

    public void start(boolean withReplicas) {
        threads.add(loop("db", 1000, this::sampleDb));
        threads.add(loop("kafka", 1000, kafkaSampler()));
        threads.add(loop("host", 1000, this::sampleHost));
        threads.add(loop("docker", 0, this::sampleDocker));
        if (withReplicas) {
            threads.add(loop("replicas", 5000, this::refreshReplicas)); // a failed list keeps the previous one
            refreshReplicas();
            threads.add(loop("nodes", 500, this::sampleNodes));
            threads.add(loop("prom", 2000, this::sampleProm));
        }
    }

    public List<ComposeCluster.Replica> replicas() {
        return replicas;
    }

    /**
     * Reads the replica list again, and follows the log of any new replica. If Docker doesn't answer,
     * keeps the list it had: a partial list made scale steps log running replicas as removed (S25, 19 Dec).
     */
    public void refreshReplicas() {
        try {
            replicas = cluster.replicas();
        } catch (IllegalStateException e) {
            System.out.println("    !! could not list the replicas, keeping the previous list: " + e.getMessage());
        }
        cluster.followLogs(replicas);
    }

    private Thread loop(String name, long periodMs, ThrowingRunnable task) {
        return Thread.ofPlatform().daemon().name("sampler-" + name).start(() -> {
            while (running) {
                long start = System.currentTimeMillis();
                try {
                    task.run();
                } catch (Exception ignored) {
                    // a failed sample is just a missing point
                }
                long sleep = periodMs - (System.currentTimeMillis() - start);
                if (sleep > 0) {
                    ComposeCluster.sleep(sleep);
                }
            }
        });
    }

    interface ThrowingRunnable {
        void run() throws Exception;
    }

    private Connection ledger;

    private void sampleDb() throws Exception {
        if (ledger == null || ledger.isClosed() || !ledger.isValid(1)) {
            ledger = Db.connect(Db.LEDGER);
        }
        Map<String, Object> s = new LinkedHashMap<>();
        s.put("t", System.currentTimeMillis());
        Map<String, Object> status = new LinkedHashMap<>();
        for (Map<String, Object> row : Db.query(ledger, adapter.statusCountsQuery())) {
            status.put(String.valueOf(row.get("status")), row.get("n"));
        }
        s.put("status", status);
        s.put("oldestPendingSec", Db.query(ledger, adapter.oldestPendingQuery()).get(0).get("age"));
        Map<String, Object> stat = Db.query(ledger, "select xact_commit, xact_rollback, deadlocks from pg_stat_database "
                + "where datname = 'ledger'").get(0);
        s.putAll(stat);
        Map<String, Object> locks = new LinkedHashMap<>();
        for (Map<String, Object> row : Db.query(ledger, "select mode || case when granted then '' else ' (waiting)' end "
                + "as k, count(*) as n from pg_locks where database = (select oid from pg_database where datname = "
                + "'ledger') group by 1")) {
            locks.put(String.valueOf(row.get("k")), row.get("n"));
        }
        s.put("locks", locks);
        Map<String, Object> waits = new LinkedHashMap<>();
        for (Map<String, Object> row : Db.query(ledger, "select coalesce(wait_event_type, 'CPU') || ':' || "
                + "coalesce(wait_event, '-') as k, count(*) as n from pg_stat_activity where datname = 'ledger' "
                + "and state = 'active' and pid <> pg_backend_pid() group by 1")) {
            waits.put(String.valueOf(row.get("k")), row.get("n"));
        }
        s.put("waits", waits);
        for (String query : adapter.extraSampleQueries()) {
            s.putAll(Db.query(ledger, query).get(0));
        }
        if (retryOverdueSql != null) {
            s.put("retryOverdue", Db.scalar(ledger, retryOverdueSql));
        }
        db.add(s);
        long[] offset = Db.clockOffsetUs(ledger);
        hostClock.add(offset);
    }

    /** Holder so close() can shut the admin client down (it reconnects forever otherwise). */
    private final Admin[] kafkaAdmin = new Admin[1];

    private ThrowingRunnable kafkaSampler() {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 3000);
        props.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 5000);
        Admin[] admin = kafkaAdmin;
        return () -> {
            if (admin[0] == null) {
                admin[0] = Admin.create(props);
            }
            Map<TopicPartition, OffsetAndMetadata> committed = admin[0].listConsumerGroupOffsets("ledger-consumer")
                    .partitionsToOffsetAndMetadata().get(3, TimeUnit.SECONDS);
            var topic = admin[0].describeTopics(List.of("account-events")).allTopicNames().get(3, TimeUnit.SECONDS)
                    .get("account-events");
            Map<TopicPartition, OffsetSpec> request = new HashMap<>();
            topic.partitions().forEach(p -> request.put(new TopicPartition("account-events", p.partition()), OffsetSpec.latest()));
            Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> ends =
                    admin[0].listOffsets(request).all().get(3, TimeUnit.SECONDS);
            long lag = 0;
            long end = 0;
            Map<String, Object> perPartition = new LinkedHashMap<>();
            for (var e : ends.entrySet()) {
                OffsetAndMetadata c = committed.get(e.getKey());
                long l = e.getValue().offset() - (c == null ? 0 : c.offset());
                lag += l;
                end += e.getValue().offset();
                perPartition.put(String.valueOf(e.getKey().partition()), l);
            }
            Map<String, Object> s = new LinkedHashMap<>();
            s.put("t", System.currentTimeMillis());
            s.put("lag", lag);
            s.put("endOffsets", end);
            s.put("partitions", perPartition);
            kafka.add(s);
        };
    }

    private void sampleNodes() {
        for (ComposeCluster.Replica r : replicas) {
            Map<String, Object> node = Http.getJson(r.url() + "/perf/node", Duration.ofMillis(800));
            Map<String, Object> s = new LinkedHashMap<>();
            s.put("t", System.currentTimeMillis());
            s.put("container", r.containerId());
            s.put("name", r.name());
            if (node == null) {
                s.put("down", true);
            } else {
                s.putAll(node);
                s.put("t", System.currentTimeMillis());
                instanceByContainer.put(r.containerId(), String.valueOf(node.get("instanceId")));
            }
            nodes.add(s);
        }
    }

    private static final Pattern METRIC = Pattern.compile("^([a-zA-Z_:][a-zA-Z0-9_:]*)(\\{[^}]*})?\\s+([-0-9.eE+NaInf]+)");
    private static final List<String> WANTED = List.of("outbox_events_published_total", "outbox_events_dispatch_failures_total",
            "outbox_dispatch_latency_seconds_sum", "outbox_dispatch_latency_seconds_count", "outbox_events_pending",
            "hikaricp_connections_pending", "hikaricp_connections_active", "hikaricp_connections_max",
            "hikaricp_connections_acquire_seconds_sum",
            "hikaricp_connections_acquire_seconds_count", "process_cpu_usage", "jvm_gc_pause_seconds_sum",
            "kafka_producer_request_latency_avg", "spring_kafka_listener_seconds_sum", "spring_kafka_listener_seconds_count");

    /** outbox-spring-boot-starter's own connection pool (Hikari pool name "outbox"); other adapters name theirs. */
    public static final String OUTBOX_POOL = "outbox";
    private static final Pattern POOL_LABEL = Pattern.compile("[{,]pool=\"([^\"]*)\"");

    /**
     * Adds one exposition line to a sample, summing series that differ only in labels, except that
     * the outbox pool's {@code hikaricp_connections_*} series are kept apart as {@code outbox_pool_*}
     * (e.g. {@code outbox_pool_pending}), so the application pool's numbers stay its own.
     */
    static void addPromLine(Map<String, Object> sample, String line) {
        addPromLine(sample, line, Map.of(), OUTBOX_POOL);
    }

    /**
     * @param canonical library metric names to the canonical ones they are stored under
     * @param outboxPool the library's own Hikari pool name, or null
     */
    static void addPromLine(Map<String, Object> sample, String line, Map<String, String> canonical, String outboxPool) {
        if (line.startsWith("#")) {
            return;
        }
        Matcher m = METRIC.matcher(line);
        if (!m.find()) {
            return;
        }
        String name = canonical.getOrDefault(m.group(1), m.group(1));
        if (!WANTED.contains(name)) {
            return;
        }
        double v;
        try {
            v = Double.parseDouble(m.group(3));
        } catch (NumberFormatException e) {
            return;
        }
        String key = name;
        if (key.startsWith("hikaricp_connections") && m.group(2) != null && outboxPool != null) {
            Matcher pool = POOL_LABEL.matcher(m.group(2));
            if (pool.find() && pool.group(1).equals(outboxPool)) {
                key = "outbox_pool" + key.substring("hikaricp_connections".length());
            }
        }
        sample.merge(key, v, (a, b) -> ((Double) a) + ((Double) b));
    }

    private void sampleProm() {
        List<String[]> targets = new ArrayList<>();
        for (ComposeCluster.Replica r : replicas) {
            targets.add(new String[]{r.containerId(), r.url()});
        }
        targets.add(new String[]{"consumer", "http://localhost:8081"});
        for (String[] target : targets) {
            String text = Http.getText(target[1] + "/actuator/prometheus", Duration.ofSeconds(2));
            if (text == null) {
                continue;
            }
            Map<String, Object> s = new LinkedHashMap<>();
            s.put("t", System.currentTimeMillis());
            s.put("container", target[0]);
            for (String line : text.split("\n")) {
                addPromLine(s, line, canonical, outboxPool);
            }
            prom.add(s);
        }
    }

    private void sampleDocker() {
        List<Map<String, Object>> stats = cluster.stats();
        if (!stats.isEmpty()) {
            Map<String, Object> s = new LinkedHashMap<>();
            s.put("t", System.currentTimeMillis());
            s.put("containers", stats);
            docker.add(s);
        } else {
            ComposeCluster.sleep(1000);
        }
    }

    private void sampleHost() {
        var os = (com.sun.management.OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();
        Map<String, Object> s = new LinkedHashMap<>();
        s.put("t", System.currentTimeMillis());
        s.put("cpu", os.getCpuLoad() * 100);
        s.put("runnerCpu", os.getProcessCpuLoad() * 100);
        host.add(s);
    }

    public long hostOffsetUs() {
        List<Long> offsets = new ArrayList<>();
        synchronized (hostClock) {
            for (long[] o : hostClock) {
                offsets.add(o[0]);
            }
        }
        Collections.sort(offsets);
        return offsets.isEmpty() ? 0 : offsets.get(offsets.size() / 2);
    }

    public Map<String, Object> lastDb() {
        synchronized (db) {
            return db.isEmpty() ? Map.of() : db.get(db.size() - 1);
        }
    }

    public Map<String, Object> lastKafka() {
        synchronized (kafka) {
            return kafka.isEmpty() ? Map.of() : kafka.get(kafka.size() - 1);
        }
    }

    @Override
    public void close() {
        running = false;
        for (Thread t : threads) {
            try {
                t.join(5000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        if (kafkaAdmin[0] != null) {
            kafkaAdmin[0].close(Duration.ofSeconds(2));
            kafkaAdmin[0] = null;
        }
        try {
            if (ledger != null) {
                ledger.close();
            }
        } catch (Exception ignored) {
            // closing
        }
    }
}
