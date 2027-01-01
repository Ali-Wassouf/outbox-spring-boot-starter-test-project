package space.aliwassouf.ledgerdemo.perf.scenario;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * {@code full} runs scenarios as written. {@code smoke} divides durations (and fault times) by 10,
 * rates by 4, and account and preload counts by 10, and caps replicas at {@link #SMOKE_MAX_REPLICAS}
 * so a smoke run doesn't starve a small Docker VM (CPU starvation makes C8 and the numbers
 * meaningless). A deep preload group (fewer than 1000 accounts) keeps its account count, so its
 * per-aggregate depth shrinks with the row count but the shape stays.
 */
public enum Scale {
    FULL(1, 1, 1),
    SMOKE(10, 4, 10);

    private final double timeDivisor;
    private final double rateDivisor;
    private final double sizeDivisor;

    Scale(double timeDivisor, double rateDivisor, double sizeDivisor) {
        this.timeDivisor = timeDivisor;
        this.rateDivisor = rateDivisor;
        this.sizeDivisor = sizeDivisor;
    }

    public static final int SMOKE_MAX_REPLICAS = 4;

    public static Scale parse(String s) {
        return valueOf(s.toUpperCase());
    }

    public Scenario apply(Scenario sc) {
        if (this == FULL) {
            return sc;
        }
        sc.warmupSec = sc.warmupSec / timeDivisor;
        capReplicas(sc);
        Scenario.Load l = sc.load;
        l.durationSec /= timeDivisor;
        l.rate /= rateDivisor;
        l.spikeRate /= rateDivisor;
        l.spikeAtSec /= timeDivisor;
        l.spikeSec /= timeDivisor;
        l.accounts = Math.max(100, (int) (l.accounts / sizeDivisor));
        l.maxInFlight = Math.max(100, (int) (l.maxInFlight / rateDivisor));
        l.distribution.pairs = Math.max(5, l.distribution.pairs);
        for (Scenario.Step s : l.steps) {
            s.rate /= rateDivisor;
            s.seconds /= timeDivisor;
        }
        for (Scenario.Variant v : sc.variants) {
            if (v.rate != null) {
                v.rate = v.rate / rateDivisor;
            }
            if (v.steps != null) {
                for (Scenario.Step s : v.steps) {
                    s.rate /= rateDivisor;
                    s.seconds /= timeDivisor;
                }
            }
        }
        for (Scenario.Fault f : sc.faults) {
            f.at /= timeDivisor;
            f.every /= timeDivisor;
            f.restartAfter = Math.max(5, f.restartAfter / timeDivisor);
            f.durationSec /= timeDivisor;
            f.count = (int) Math.ceil(f.count / sizeDivisor);
            f.settings = scaleChaos(f.settings);
        }
        sc.chaos = scaleChaos(sc.chaos);
        if (sc.preload != null) {
            sc.preload.pendingRows = (long) (sc.preload.pendingRows / sizeDivisor);
            sc.preload.accounts = Math.max(100, (int) (sc.preload.accounts / sizeDivisor));
            for (Scenario.PreloadGroup g : sc.preload.groups) {
                g.rows = Math.max(1, (long) (g.rows / sizeDivisor));
                if (g.accounts >= 1000) {
                    g.accounts = Math.max(100, (int) (g.accounts / sizeDivisor));
                }
            }
        }
        if (sc.claimCaptureAtSec != null) {
            sc.claimCaptureAtSec = Math.max(5, sc.claimCaptureAtSec / timeDivisor);
        }
        if (sc.consumerOnly != null) {
            sc.consumerOnly.messages = (long) (sc.consumerOnly.messages / sizeDivisor);
            sc.consumerOnly.accounts = Math.max(100, (int) (sc.consumerOnly.accounts / sizeDivisor));
        }
        return sc;
    }

    private static void capReplicas(Scenario sc) {
        int max = SMOKE_MAX_REPLICAS;
        boolean capped = false;
        if (sc.topology.replicas > max) {
            sc.topology.replicas = max;
            capped = true;
        }
        sc.topology.skewed = Math.min(sc.topology.skewed, sc.topology.replicas);
        for (Scenario.Variant v : sc.variants) {
            if (v.replicas != null && v.replicas > max) {
                v.replicas = max;
                capped = true;
            }
        }
        for (Scenario.Fault f : sc.faults) {
            // Capping turns S25's 5, 6 ... 10 ... 5 into a row of 4s, each logged as "4 -> 4 replicas"
            // without changing anything; a repeated count is dropped, so smoke runs 2, 3, 4, 3, 2.
            List<Integer> counts = new ArrayList<>();
            for (int n : f.sequence) {
                int c = Math.min(n, max);
                capped |= c != n;
                if (counts.isEmpty() || counts.get(counts.size() - 1) != c) {
                    counts.add(c);
                }
            }
            f.sequence = counts;
        }
        if (capped) {
            sc.scaleNote = "smoke: replicas capped at " + max;
        }
    }

    private Map<String, Object> scaleChaos(Map<String, Object> settings) {
        if (settings == null) {
            return null;
        }
        Map<String, Object> copy = new LinkedHashMap<>(settings);
        if (copy.get("slowdownSeconds") instanceof Number n) {
            copy.put("slowdownSeconds", n.doubleValue() / timeDivisor);
        }
        return copy;
    }
}
