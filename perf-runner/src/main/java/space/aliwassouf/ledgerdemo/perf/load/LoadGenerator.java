package space.aliwassouf.ledgerdemo.perf.load;

import space.aliwassouf.ledgerdemo.perf.scenario.Scenario;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Supplier;

/**
 * Open-model load (finding T9): requests fire on a schedule computed from the scenario's rate
 * shape, each on its own virtual thread, whatever the system's response time. In-flight requests
 * are capped; when the cap is reached the schedule falls behind, which shows up as schedule lag
 * and as latency (measured from the intended time) rather than as memory exhaustion.
 */
public class LoadGenerator {

    private final HttpClient client = HttpClient.newBuilder()
            .version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(Duration.ofSeconds(5))
            .executor(Executors.newVirtualThreadPerTaskExecutor())
            .build();

    private final ConcurrentLinkedQueue<RequestRecord> records = new ConcurrentLinkedQueue<>();
    private final AtomicLong inFlight = new AtomicLong();
    private final AtomicLong maxScheduleLagUs = new AtomicLong();
    private volatile boolean stopped;

    public static long nowUs() {
        Instant now = Instant.now();
        return now.getEpochSecond() * 1_000_000L + now.getNano() / 1_000;
    }

    public long inFlight() {
        return inFlight.get();
    }

    public void stop() {
        stopped = true;
    }

    /**
     * Runs the whole schedule; returns when every request has completed.
     *
     * @param baseUrl where each request goes (nginx, or round-robin over replicas)
     */
    public List<RequestRecord> run(Scenario.Load load, KeyDistribution keys, Supplier<String> baseUrl) {
        return run(load, keys, baseUrl, () -> false, 0);
    }

    /**
     * As {@link #run(Scenario.Load, KeyDistribution, Supplier)}, but past the scheduled duration the
     * load goes on, at the rate the shape has there, while {@code extend} is true, for at most
     * {@code maxExtraSec} more seconds. A rolling restart uses this so its last stops happen under load.
     */
    public List<RequestRecord> run(Scenario.Load load, KeyDistribution keys, Supplier<String> baseUrl,
                                   java.util.function.BooleanSupplier extend, double maxExtraSec) {
        Map<String, Double> mix = load.mix;
        String[] ops = mix.keySet().toArray(String[]::new);
        double[] cumulative = new double[ops.length];
        double total = 0;
        for (int i = 0; i < ops.length; i++) {
            total += mix.get(ops[i]);
            cumulative[i] = total;
        }
        SplittableRandom random = new SplittableRandom(load.seed);
        Semaphore permits = new Semaphore(load.maxInFlight);
        double duration = load.totalSeconds();
        Duration timeout = Duration.ofMillis(load.timeoutMs);

        long anchorNano = System.nanoTime();
        long anchorUs = nowUs();
        double t = 0;
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            while ((t < duration || (t < duration + maxExtraSec && extend.getAsBoolean())) && !stopped) {
                double rate = Math.max(0.01, load.rateAt(t));
                long intendedNano = anchorNano + (long) (t * 1e9);
                long wait = intendedNano - System.nanoTime();
                if (wait > 0) {
                    LockSupport.parkNanos(wait);
                }
                permits.acquireUninterruptibly();
                long intendedUs = anchorUs + (long) (t * 1e6);
                double u = random.nextDouble() * total;
                String op = ops[ops.length - 1];
                for (int i = 0; i < ops.length; i++) {
                    if (u < cumulative[i]) {
                        op = ops[i];
                        break;
                    }
                }
                HttpRequest request = build(op, keys, random.split(), baseUrl.get(), timeout, load.overdrawShare);
                String finalOp = op;
                inFlight.incrementAndGet();
                executor.submit(() -> {
                    try {
                        execute(finalOp, request, intendedUs);
                    } finally {
                        inFlight.decrementAndGet();
                        permits.release();
                    }
                });
                t += 1.0 / rate;
            }
            executor.shutdown();
            executor.awaitTermination(load.timeoutMs + 30_000L, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        return new ArrayList<>(records);
    }

    public long maxScheduleLagUs() {
        return maxScheduleLagUs.get();
    }

    private void execute(String op, HttpRequest request, long intendedUs) {
        long start = nowUs();
        maxScheduleLagUs.accumulateAndGet(start - intendedUs, Math::max);
        try {
            HttpResponse<Void> response = client.send(request, HttpResponse.BodyHandlers.discarding());
            String header = response.headers().firstValue("X-Transaction-Ids").orElse("");
            String[] ids = header.isBlank() ? new String[0] : header.split(",");
            boolean lockFailure = response.headers().firstValue("X-Lock-Failure").isPresent();
            records.add(new RequestRecord(op, intendedUs, start, nowUs(), response.statusCode(), ids, lockFailure,
                    request.uri().getPort() + "", null));
        } catch (Exception e) {
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            records.add(new RequestRecord(op, intendedUs, start, nowUs(), -1, new String[0], false,
                    request.uri().getPort() + "", e.getClass().getSimpleName()));
        }
    }

    private static HttpRequest build(String op, KeyDistribution keys, SplittableRandom random, String base,
            Duration timeout, double overdrawShare) {
        String path;
        String body;
        switch (op) {
            case "withdraw" -> {
                UUID account = keys.pick(random);
                long amount = random.nextDouble() < overdrawShare ? 1_000_000_000_000L : 50 + random.nextInt(450);
                path = "/accounts/" + account + "/withdraw";
                body = "{\"amountCents\":" + amount + "}";
            }
            case "transfer" -> {
                UUID[] pair = keys.pickTwo(random);
                path = "/accounts/transfer";
                body = "{\"fromAccountId\":\"" + pair[0] + "\",\"toAccountId\":\"" + pair[1]
                        + "\",\"amountCents\":" + (50 + random.nextInt(450)) + "}";
            }
            case "multiPublish" -> {
                UUID[] pair = keys.pickPair(random);
                path = "/perf/multi-publish";
                body = "{\"accountIds\":[\"" + pair[0] + "\",\"" + pair[1] + "\"]}";
            }
            default -> {
                UUID account = keys.pick(random);
                path = "/accounts/" + account + "/deposit";
                body = "{\"amountCents\":" + (100 + random.nextInt(900)) + "}";
            }
        }
        return HttpRequest.newBuilder(URI.create(base + path)).timeout(timeout)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body)).build();
    }
}
