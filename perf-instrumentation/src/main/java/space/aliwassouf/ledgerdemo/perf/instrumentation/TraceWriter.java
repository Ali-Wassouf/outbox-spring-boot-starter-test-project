package space.aliwassouf.ledgerdemo.perf.instrumentation;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * One background thread drains a bounded queue into {@code trace-<node>.ndjson}. Producers never
 * block: when the queue is full the entry is dropped and counted (reported as a DROPS line and by
 * {@link #dropped()}). The file is flushed whenever the queue runs empty, so a {@code docker kill}
 * loses at most what was still queued.
 */
public class TraceWriter implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(TraceWriter.class);

    private final BlockingQueue<Map<String, Object>> queue;
    private final AtomicLong dropped = new AtomicLong();
    private final AtomicLong written = new AtomicLong();
    private final ObjectMapper mapper = JsonMapper.builder().build();
    private final BufferedWriter out;
    private final Thread thread;
    private volatile boolean running = true;

    public TraceWriter(Path file, int capacity) throws IOException {
        Files.createDirectories(file.getParent());
        this.queue = new ArrayBlockingQueue<>(capacity);
        this.out = Files.newBufferedWriter(file, StandardCharsets.UTF_8,
                StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        this.thread = Thread.ofPlatform().daemon().name("perf-trace-writer").start(this::run);
        log.info("Perf trace enabled, writing {}", file);
    }

    void offer(Map<String, Object> entry) {
        if (!queue.offer(entry)) {
            dropped.incrementAndGet();
        }
    }

    public long dropped() {
        return dropped.get();
    }

    public long written() {
        return written.get();
    }

    private void run() {
        List<Map<String, Object>> drained = new ArrayList<>(1024);
        while (running || !queue.isEmpty()) {
            try {
                Map<String, Object> first = queue.poll(200, TimeUnit.MILLISECONDS);
                if (first == null) {
                    continue;
                }
                drained.add(first);
                queue.drainTo(drained, 4096);
                for (Map<String, Object> entry : drained) {
                    out.write(mapper.writeValueAsString(entry));
                    out.write('\n');
                }
                written.addAndGet(drained.size());
                drained.clear();
                if (queue.isEmpty()) {
                    out.flush();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (IOException | RuntimeException e) {
                log.warn("Trace write failed", e);
                drained.clear();
            }
        }
    }

    @Override
    public void close() {
        Trace.uninstall(this);
        running = false;
        try {
            thread.join(2000);
            out.flush();
            out.close();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (IOException e) {
            log.warn("Could not close trace file", e);
        }
    }
}
