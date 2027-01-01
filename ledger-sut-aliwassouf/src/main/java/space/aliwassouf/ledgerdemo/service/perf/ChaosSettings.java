package space.aliwassouf.ledgerdemo.service.perf;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.Set;

/**
 * Downstream faults, set at runtime through {@code POST /perf/chaos} (finding T14). Every field
 * defaults to "off". Rates are probabilities in [0, 1].
 *
 * @param latencyMedianMs           extra send latency, lognormal with this median ...
 * @param latencyP99Ms              ... and this p99 (equal to the median means a fixed delay)
 * @param slowdownFactor            multiplies the extra latency and the real send time while active
 * @param slowdownSeconds           how long the slowdown lasts from when the settings are applied
 *                                  (0 = until changed)
 * @param transientFailureRate      throw before sending
 * @param poisonRate                share of business transactions that always fail, chosen by
 *                                  hashing the business tx id ({@link #poisoned}), so the runner
 *                                  knows which ones without asking
 * @param poisonTxIds               explicit business tx ids that always fail
 * @param hangRate                  hang for {@code hangMs} before sending
 * @param hangIgnoreInterruptShare  share of hangs that ignore interrupts and then send late
 * @param hangMs                    hang length; should exceed outbox.relay.handler-timeout
 * @param ackSlowRate               send, wait for the ack, then sleep {@code ackSlowMs}
 * @param ackSlowMs                 see above
 */
public record ChaosSettings(
        double latencyMedianMs,
        double latencyP99Ms,
        double slowdownFactor,
        double slowdownSeconds,
        double transientFailureRate,
        double poisonRate,
        Set<String> poisonTxIds,
        double hangRate,
        double hangIgnoreInterruptShare,
        long hangMs,
        double ackSlowRate,
        long ackSlowMs) {

    public static ChaosSettings off() {
        return new ChaosSettings(0, 0, 1, 0, 0, 0, Set.of(), 0, 0, 0, 0, 0);
    }

    /**
     * JSON entry point: a missing field means "off". perf-runner posts only the fields a scenario sets
     * (and {@code {}} to switch chaos off), and Jackson 3 rejects a missing primitive by default, so
     * without this every such POST failed with 400 and the run silently went without chaos.
     */
    @JsonCreator
    static ChaosSettings fromJson(
            @JsonProperty("latencyMedianMs") Double latencyMedianMs,
            @JsonProperty("latencyP99Ms") Double latencyP99Ms,
            @JsonProperty("slowdownFactor") Double slowdownFactor,
            @JsonProperty("slowdownSeconds") Double slowdownSeconds,
            @JsonProperty("transientFailureRate") Double transientFailureRate,
            @JsonProperty("poisonRate") Double poisonRate,
            @JsonProperty("poisonTxIds") Set<String> poisonTxIds,
            @JsonProperty("hangRate") Double hangRate,
            @JsonProperty("hangIgnoreInterruptShare") Double hangIgnoreInterruptShare,
            @JsonProperty("hangMs") Long hangMs,
            @JsonProperty("ackSlowRate") Double ackSlowRate,
            @JsonProperty("ackSlowMs") Long ackSlowMs) {
        return new ChaosSettings(or(latencyMedianMs, 0), or(latencyP99Ms, 0), or(slowdownFactor, 1),
                or(slowdownSeconds, 0), or(transientFailureRate, 0), or(poisonRate, 0), poisonTxIds,
                or(hangRate, 0), or(hangIgnoreInterruptShare, 0), hangMs == null ? 0 : hangMs,
                or(ackSlowRate, 0), ackSlowMs == null ? 0 : ackSlowMs);
    }

    private static double or(Double value, double fallback) {
        return value == null ? fallback : value;
    }

    public ChaosSettings {
        poisonTxIds = poisonTxIds == null ? Set.of() : Set.copyOf(poisonTxIds);
        if (slowdownFactor <= 0) {
            slowdownFactor = 1;
        }
    }

    /** Same function as perf-runner's: CRC32("poison:" + btx) mod 1,000,000 below rate * 1e6. */
    public boolean poisoned(String businessTxId) {
        if (businessTxId == null) {
            return false;
        }
        if (poisonTxIds.contains(businessTxId)) {
            return true;
        }
        if (poisonRate <= 0) {
            return false;
        }
        java.util.zip.CRC32 crc = new java.util.zip.CRC32();
        crc.update(("poison:" + businessTxId).getBytes(java.nio.charset.StandardCharsets.UTF_8));
        return crc.getValue() % 1_000_000 < Math.round(poisonRate * 1_000_000);
    }
}
