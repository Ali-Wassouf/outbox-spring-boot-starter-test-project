package space.aliwassouf.ledgerdemo.perf.instrumentation;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Every 10s writes a CLOCK line: local time before and after reading Postgres
 * {@code clock_timestamp()}, so the runner can put every node's trace on Postgres time
 * (offset = pg - (before + after) / 2, error bound = (after - before) / 2). Also writes a DROPS
 * line with the writer's drop count, which the report surfaces as harness health. Uses its own
 * short-lived connection so it never competes with the app's pool for long.
 */
public class ClockLineEmitter implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(ClockLineEmitter.class);

    private final TraceWriter writer;
    private final DataSource dataSource;
    private final ScheduledExecutorService executor;

    public ClockLineEmitter(TraceWriter writer, DataSource dataSource) {
        this.writer = writer;
        this.dataSource = dataSource;
        this.executor = Executors.newSingleThreadScheduledExecutor(
                Thread.ofPlatform().daemon().name("perf-clock").factory());
        executor.scheduleWithFixedDelay(this::emit, 1, 10, TimeUnit.SECONDS);
    }

    private void emit() {
        try {
            if (dataSource != null) {
                try (Connection c = dataSource.getConnection(); Statement s = c.createStatement()) {
                    long before = Trace.nowMicros();
                    long pg;
                    try (ResultSet rs = s.executeQuery(
                            "select (extract(epoch from clock_timestamp()) * 1000000)::bigint")) {
                        rs.next();
                        pg = rs.getLong(1);
                    }
                    long after = Trace.nowMicros();
                    Trace.entry("CLOCK").at(after).put("before", before).put("after", after).put("pg", pg).emit();
                }
            }
            Trace.entry("DROPS").put("dropped", writer.dropped()).put("written", writer.written()).emit();
        } catch (Exception e) {
            log.debug("CLOCK line failed", e);
        }
    }

    @Override
    public void close() {
        executor.shutdownNow();
    }
}
