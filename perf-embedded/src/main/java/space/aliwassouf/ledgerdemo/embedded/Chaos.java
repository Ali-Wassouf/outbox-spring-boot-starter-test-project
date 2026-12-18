package space.aliwassouf.ledgerdemo.embedded;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import java.util.zip.CRC32;

/** The downstream's behaviour, shared by every instance in the JVM (the ChaosTransport rules). */
final class Chaos {

    static volatile double latencyMedianMs = 3;
    static volatile double latencyP99Ms = 15;
    static volatile double slowdownFactor = 1;
    static volatile long slowdownUntilNs;
    static volatile double transientFailureRate;
    static volatile double poisonRate;
    static volatile Set<String> poisonTxIds = Set.of();
    static volatile double hangRate;
    static volatile double hangIgnoreInterruptShare;
    static volatile long hangMs = 15_000;

    private Chaos() {
    }

    static void apply(Map<String, Object> s) {
        latencyMedianMs = 3;
        latencyP99Ms = 15;
        slowdownFactor = 1;
        slowdownUntilNs = 0;
        transientFailureRate = 0;
        poisonRate = 0;
        hangRate = 0;
        hangIgnoreInterruptShare = 0;
        if (s == null) {
            return;
        }
        latencyMedianMs = d(s, "latencyMedianMs", latencyMedianMs);
        latencyP99Ms = Math.max(latencyMedianMs, d(s, "latencyP99Ms", latencyP99Ms));
        slowdownFactor = d(s, "slowdownFactor", 1);
        double slowSec = d(s, "slowdownSeconds", 0);
        slowdownUntilNs = slowSec > 0 ? System.nanoTime() + (long) (slowSec * 1e9) : 0;
        transientFailureRate = d(s, "transientFailureRate", 0);
        poisonRate = d(s, "poisonRate", 0);
        hangRate = d(s, "hangRate", 0);
        hangIgnoreInterruptShare = d(s, "hangIgnoreInterruptShare", 0);
        hangMs = (long) d(s, "hangMs", 15_000);
        if (s.get("poisonTxIds") instanceof java.util.List<?> l) {
            poisonTxIds = Set.copyOf(l.stream().map(String::valueOf).toList());
        }
    }

    /** Same selection as the compose ChaosTransport and the runner's checks. */
    static boolean poisoned(String txId) {
        if (txId == null) {
            return false;
        }
        if (poisonTxIds.contains(txId)) {
            return true;
        }
        CRC32 crc = new CRC32();
        crc.update(("poison:" + txId).getBytes(StandardCharsets.UTF_8));
        return crc.getValue() % 1_000_000 < poisonRate * 1_000_000;
    }

    static boolean poisoned(String txId, double rate) {
        CRC32 crc = new CRC32();
        crc.update(("poison:" + txId).getBytes(StandardCharsets.UTF_8));
        return crc.getValue() % 1_000_000 < rate * 1_000_000;
    }

    static long latencyMicros() {
        double sigma = Math.log(latencyP99Ms / latencyMedianMs) / 2.326;
        double ms = latencyMedianMs * Math.exp(sigma * ThreadLocalRandom.current().nextGaussian());
        if (slowdownUntilNs > 0 && System.nanoTime() < slowdownUntilNs) {
            ms *= slowdownFactor;
        }
        return (long) (ms * 1000);
    }

    private static double d(Map<String, Object> s, String key, double dflt) {
        return s.get(key) instanceof Number n ? n.doubleValue() : dflt;
    }
}
