package space.aliwassouf.ledgerdemo.service.perf;

import com.zaxxer.hikari.HikariDataSource;
import com.zaxxer.hikari.HikariPoolMXBean;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import space.aliwassouf.ledgerdemo.perf.instrumentation.Trace;
import space.aliwassouf.ledgerdemo.service.account.AccountService;
import space.aliwassouf.outbox.core.partition.PartitionAssignmentCalculator;
import space.aliwassouf.outbox.core.partition.PartitionRange;
import space.aliwassouf.outbox.core.partition.RelayInstanceRegistrar;

import javax.sql.DataSource;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

@RestController
@RequestMapping("/perf")
@ConditionalOnProperty(prefix = "perf", name = "enabled", havingValue = "true")
public class PerfController {

    private final ChaosControl chaos;
    private final AccountService accountService;
    private final RelayInstanceRegistrar registrar;
    private final ObjectProvider<PartitionAssignmentCalculator> calculator;
    private final DataSource dataSource;
    private final JdbcTemplate jdbc;
    private final java.time.Clock wallClock;

    public PerfController(ChaosControl chaos, AccountService accountService, RelayInstanceRegistrar registrar,
            ObjectProvider<PartitionAssignmentCalculator> calculator, DataSource dataSource, java.time.Clock perfWallClock) {
        this.wallClock = perfWallClock;
        this.chaos = chaos;
        this.accountService = accountService;
        this.registrar = registrar;
        this.calculator = calculator;
        this.dataSource = dataSource;
        this.jdbc = new JdbcTemplate(dataSource);
    }

    @PostMapping("/chaos")
    public ChaosSettings setChaos(@RequestBody ChaosSettings settings) {
        chaos.apply(settings);
        return chaos.settings();
    }

    @GetMapping("/chaos")
    public ChaosSettings getChaos() {
        return chaos.settings();
    }

    public record MultiPublishRequest(List<UUID> accountIds) {
    }

    /** L5 test endpoint (finding T15): publishes for the accounts in the given order, no account locks. */
    @PostMapping("/multi-publish")
    public ResponseEntity<Void> multiPublish(@RequestBody MultiPublishRequest request) {
        List<UUID> ids = accountService.multiPublish(request.accountIds());
        return ResponseEntity.noContent()
                .header("X-Transaction-Ids", ids.stream().map(UUID::toString).collect(Collectors.joining(",")))
                .build();
    }

    /** One replica's view of itself, sampled by perf-runner every 500ms (findings T10, T16). */
    @GetMapping("/node")
    public Map<String, Object> node() {
        Map<String, Object> node = new LinkedHashMap<>();
        node.put("node", Trace.node());
        node.put("instanceId", registrar.instanceId());
        node.put("t", System.currentTimeMillis());
        PartitionAssignmentCalculator calc = calculator.getIfAvailable();
        if (calc != null) {
            PartitionRange range = calc.currentRange();
            node.put("partitionStart", range.isEmpty() ? null : range.start());
            node.put("partitionEnd", range.isEmpty() ? null : range.end());
        }
        try {
            Timestamp hb = jdbc.query("select last_heartbeat_at from relay_instance where instance_id = ?",
                    rs -> rs.next() ? rs.getTimestamp(1) : null, registrar.instanceId());
            node.put("lastHeartbeatAt", hb == null ? null : hb.toInstant().toEpochMilli());
            // Computed here, on this container's clock, so host/VM clock skew can't distort it (C8, L4).
            node.put("heartbeatAgeMs", hb == null ? null : System.currentTimeMillis() - hb.toInstant().toEpochMilli());
        } catch (RuntimeException e) {
            node.put("lastHeartbeatAt", null);
        }
        try {
            HikariPoolMXBean pool = dataSource.unwrap(HikariDataSource.class).getHikariPoolMXBean();
            node.put("hikariActive", pool.getActiveConnections());
            node.put("hikariIdle", pool.getIdleConnections());
            node.put("hikariTotal", pool.getTotalConnections());
            node.put("hikariWaiting", pool.getThreadsAwaitingConnection());
        } catch (Exception e) {
            node.put("hikariError", e.getClass().getSimpleName());
        }
        List<Map<String, String>> threads = new ArrayList<>();
        for (Thread t : Thread.getAllStackTraces().keySet()) {
            if (t.getName().startsWith("outbox-") || t.getName().startsWith("scheduling-")) {
                threads.add(Map.of("name", t.getName(), "state", t.getState().name()));
            }
        }
        node.put("threads", threads);
        try {
            // H3/L8: this replica's wall clock (perf.clock-skew applied, see PerfClockSkewConfiguration)
            // against Postgres, positive = this replica runs ahead: the clock the relay's OutboxClock is based on.
            long before = wallClock.millis();
            Long dbMs = jdbc.queryForObject("select (extract(epoch from clock_timestamp()) * 1000)::bigint", Long.class);
            long after = wallClock.millis();
            if (dbMs != null) {
                node.put("clockOffsetMs", (before + after) / 2 - dbMs);
                node.put("clockRttMs", after - before);
            }
        } catch (RuntimeException e) {
            node.put("clockOffsetMs", null);
        }
        node.put("clockSkew", System.getenv("PERF_CLOCK_SKEW"));
        Runtime rt = Runtime.getRuntime();
        node.put("heapUsedMb", (rt.totalMemory() - rt.freeMemory()) / (1024 * 1024));
        return node;
    }
}
