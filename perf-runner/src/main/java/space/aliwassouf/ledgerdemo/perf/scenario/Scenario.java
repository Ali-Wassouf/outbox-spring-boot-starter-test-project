package space.aliwassouf.ledgerdemo.perf.scenario;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * One scenario, read from {@code scenarios/<id>.yaml}. Values are for the {@code full} scale;
 * {@link Scale} derives the others. Public fields, bound by Jackson.
 */
public class Scenario {

    public String id;
    public String name;
    public String proves;
    /** C = compose suite, E = perf-embedded. */
    public List<String> where = List.of("C");
    public List<String> findings = List.of();
    public Topology topology = new Topology();
    public Load load = new Load();
    /** Chaos settings applied to every replica before the window (see ChaosSettings). */
    public Map<String, Object> chaos;
    public List<Fault> faults = new ArrayList<>();
    public List<Variant> variants = new ArrayList<>();
    public double warmupSec = 60;
    public double drainTimeoutSec = 900;
    /** Invariants checked; others are reported as SKIP. */
    public List<String> invariants = List.of("C1", "C2", "C3", "C5", "C6", "C7", "C8", "C9", "C10", "C11",
            "C12", "C15", "C19", "C21", "C22");
    /**
     * H1: the perf-only audit trigger on outbox_event (db/migration/perf, PERF_AUDIT=true). The
     * audit-based invariants (C12, C15, C19, C21) are SKIP without it. On for correctness
     * scenarios, off for pure throughput numbers; every report labels which it used.
     */
    public boolean audit;
    /** When the claim query panel captures the live claim statement and its plan (s after start). */
    public Double claimCaptureAtSec;
    /** Set by {@link Scale} when it changed the topology (e.g. "smoke: replicas capped at 4"). */
    public String scaleNote;
    public Preload preload;
    public ConsumerOnly consumerOnly;
    /** Outbox versions to run (S16 compares the release with the SNAPSHOT); empty = the configured one. */
    public List<String> outboxVersions = List.of();
    /** Other scenarios whose runs S16 repeats per version. */
    public List<String> repeatScenarios = List.of();
    /**
     * Library features (adapter Feature names) the scenario can't run without, beyond the ones its
     * setup implies (see {@link #requiredFeatures()}). With an adapter that lacks one, the whole
     * scenario is a SKIP with the reason.
     */
    public List<String> requires = List.of();

    /** {@link #requires}, plus PRELOAD for a preload, REQUEUE for a requeue fault and CLEANUP for aged rows. */
    public java.util.Set<String> requiredFeatures() {
        java.util.Set<String> all = new java.util.LinkedHashSet<>(requires);
        if (preload != null) {
            all.add("PRELOAD");
        }
        for (Fault f : faults) {
            if ("requeue".equals(f.type)) {
                all.add("REQUEUE");
            } else if ("age-rows".equals(f.type)) {
                all.add("CLEANUP");
            }
        }
        return all;
    }

    public static class Topology {
        public int replicas = 1;
        public Map<String, String> env = new LinkedHashMap<>();
        /** "perf" adds docker-compose.perf.yml (S15). */
        public String profile;
        /**
         * H3: how many of {@code replicas} run the libfaketime image (service ledger-service-skewed,
         * compose profile "skew") with FAKETIME from the env key SKEW (e.g. "+20s").
         */
        public int skewed;
    }

    public static class Load {
        public int accounts = 10_000;
        public Distribution distribution = new Distribution();
        public double rate = 100;
        /** constant, steps or spike. */
        public String shape = "constant";
        public List<Step> steps = new ArrayList<>();
        public double spikeRate;
        public double spikeAtSec;
        public double spikeSec;
        public double durationSec = 600;
        public Map<String, Double> mix = new LinkedHashMap<>(Map.of("deposit", 0.4, "withdraw", 0.3, "transfer", 0.3));
        public int maxInFlight = 2000;
        /** Send straight to the replicas instead of through nginx. */
        public boolean direct;
        public int timeoutMs = 10_000;
        /** Share of withdrawals that ask for far more than the balance: must 409 and publish nothing. */
        public double overdrawShare = 0.01;
        public long seed = 42;

        public double totalSeconds() {
            if ("steps".equals(shape) && !steps.isEmpty()) {
                return steps.stream().mapToDouble(s -> s.seconds).sum();
            }
            return durationSec;
        }

        public double rateAt(double t) {
            switch (shape) {
                case "steps" -> {
                    double acc = 0;
                    for (Step s : steps) {
                        acc += s.seconds;
                        if (t < acc) {
                            return s.rate;
                        }
                    }
                    return steps.isEmpty() ? rate : steps.get(steps.size() - 1).rate;
                }
                case "spike" -> {
                    return t >= spikeAtSec && t < spikeAtSec + spikeSec ? spikeRate : rate;
                }
                default -> {
                    return rate;
                }
            }
        }
    }

    public static class Distribution {
        /** uniform, zipf, hot or opposingPairs. */
        public String type = "uniform";
        public double s = 1.1;
        /** hot: share of requests that go to the one hot account. */
        public double share = 0.1;
        /** opposingPairs: number of account pairs. */
        public int pairs = 25;
    }

    public static class Step {
        public double rate;
        public double seconds;
    }

    public static class Fault {
        /** kill, stop, chaos, toxic, cut, churn, age-rows, scale, requeue. */
        public String type;
        public double at;
        public double every;
        public double restartAfter = 20;
        public double durationSec;
        /** kill/stop target: processing (a replica holding PROCESSING rows) or random. */
        public String target = "random";
        public String proxy;
        public double latencyMs;
        public int timeoutSec = 30;
        public Map<String, Object> settings;
        public int count;
        /** stop: go through every replica in turn. */
        public boolean rolling;
        /** scale: the replica count for each firing in turn (graceful scale-down). */
        public List<Integer> sequence = new ArrayList<>();
        /** requeue: RequeueFilter.orderSafeOnly (null = the library default for the ordering). */
        public Boolean orderSafeOnly;
        /** requeue: only this event type (null = all). */
        public String eventType;
    }

    public static class Variant {
        public String name;
        public Integer replicas;
        public Map<String, String> env = new LinkedHashMap<>();
        public Distribution distribution;
        public Double rate;
        public List<Step> steps;
        /** Modes this variant runs in (C, E); null = every mode of the scenario. */
        public List<String> where;
        /**
         * Expected-fail control: these invariants must FAIL in this variant (it induces the
         * violation on purpose, to prove the check). A FAIL is reported as detected and does not fail
         * the run; a PASS fails it, because the check missed the violation.
         */
        public List<String> expectFail = List.of();
        /**
         * In a control variant: invariants the induced fault may legitimately break too (a premature
         * reap also overlaps claims, C12). A FAIL is reported as INFO instead of failing the run.
         */
        public List<String> mayFail = List.of();
    }

    public static class Preload {
        public long pendingRows;
        public int accounts = 10_000;
        /** Skewed preload (S23): each group puts {@code rows} versions over its own {@code accounts}. */
        public List<PreloadGroup> groups = new ArrayList<>();

        public long totalRows() {
            return groups.isEmpty() ? pendingRows : groups.stream().mapToLong(g -> g.rows).sum();
        }
    }

    public static class PreloadGroup {
        public long rows;
        public int accounts;
    }

    public static class ConsumerOnly {
        public long messages = 500_000;
        public int accounts = 10_000;
    }
}
