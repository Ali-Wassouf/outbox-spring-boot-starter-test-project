package space.aliwassouf.ledgerdemo.service.perf;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import space.aliwassouf.ledgerdemo.perf.instrumentation.Trace;

/**
 * Scenario S15 (finding L4): app {@code @Scheduled} jobs that block for a long time. If the outbox
 * shared the app's TaskScheduler, they would starve its heartbeat and the instance would drop out
 * of the live list. Enabled by docker-compose.perf.yml via {@code perf.scheduler-stealing.enabled}.
 */
@Configuration
@EnableScheduling
@ConditionalOnProperty(prefix = "perf.scheduler-stealing", name = "enabled", havingValue = "true")
public class SchedulerStealingJobs {

    @Scheduled(fixedDelay = 100)
    public void blockingJobA() throws InterruptedException {
        block("A");
    }

    @Scheduled(fixedDelay = 100)
    public void blockingJobB() throws InterruptedException {
        block("B");
    }

    @Scheduled(fixedDelay = 100)
    public void blockingJobC() throws InterruptedException {
        block("C");
    }

    private void block(String job) throws InterruptedException {
        Trace.entry("FAULT").put("kind", "scheduled-block").put("job", job).emit();
        Thread.sleep(45_000);
    }
}
