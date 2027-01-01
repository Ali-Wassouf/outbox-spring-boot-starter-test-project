package space.aliwassouf.ledgerdemo.perf.instrumentation;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;

import javax.sql.DataSource;
import java.io.IOException;
import java.net.InetAddress;
import java.nio.file.Path;

/**
 * Installs the tracer when {@code perf.trace.enabled=true}. Properties:
 * {@code perf.trace.dir} (default /perf-out), {@code perf.trace.sample-percent} (default 1),
 * {@code perf.trace.queue-capacity} (default 200000), {@code perf.node} (default hostname).
 */
@AutoConfiguration
@ConditionalOnProperty(prefix = "perf.trace", name = "enabled", havingValue = "true")
public class PerfTraceAutoConfiguration {

    @Bean(destroyMethod = "close")
    public TraceWriter perfTraceWriter(Environment env) throws IOException {
        String node = env.getProperty("perf.node", hostname());
        String dir = env.getProperty("perf.trace.dir", "/perf-out");
        double percent = env.getProperty("perf.trace.sample-percent", Double.class, 1.0);
        int capacity = env.getProperty("perf.trace.queue-capacity", Integer.class, 200_000);
        TraceWriter writer = new TraceWriter(Path.of(dir, "trace-" + node + ".ndjson"), capacity);
        Trace.install(writer, new Sampling(percent), node);
        Trace.entry("NODE").put("event", "START").put("app", env.getProperty("spring.application.name"))
                .put("samplePercent", percent).emit();
        return writer;
    }

    @Bean
    public ClockLineEmitter perfClockLineEmitter(TraceWriter writer, ObjectProvider<DataSource> dataSource) {
        return new ClockLineEmitter(writer, dataSource.getIfAvailable());
    }

    @Bean
    public SmartLifecycle perfTraceStopMarker() {
        return new SmartLifecycle() {
            private volatile boolean running;

            @Override
            public void start() {
                running = true;
            }

            @Override
            public void stop() {
                Trace.entry("NODE").put("event", "STOP").emit();
                running = false;
            }

            @Override
            public boolean isRunning() {
                return running;
            }

            @Override
            public int getPhase() {
                return Integer.MAX_VALUE; // stops first, before the outbox lifecycle
            }
        };
    }

    static String hostname() {
        String env = System.getenv("HOSTNAME");
        if (env != null && !env.isBlank()) {
            return env;
        }
        try {
            return InetAddress.getLocalHost().getHostName();
        } catch (IOException e) {
            return "node";
        }
    }
}
