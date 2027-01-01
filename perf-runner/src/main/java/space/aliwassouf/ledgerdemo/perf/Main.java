package space.aliwassouf.ledgerdemo.perf;

import space.aliwassouf.ledgerdemo.perf.adapter.Feature;
import space.aliwassouf.ledgerdemo.perf.adapter.OutboxAdapter;
import space.aliwassouf.ledgerdemo.perf.adapter.OutboxAdapters;
import space.aliwassouf.ledgerdemo.perf.analysis.ExpectationEvaluator;
import space.aliwassouf.ledgerdemo.perf.analysis.InvariantChecker;
import space.aliwassouf.ledgerdemo.perf.analysis.Verdict;
import space.aliwassouf.ledgerdemo.perf.cluster.ComposeCluster;
import space.aliwassouf.ledgerdemo.perf.provenance.BuildInfoVerifier;
import space.aliwassouf.ledgerdemo.perf.report.ReportWriter;
import space.aliwassouf.ledgerdemo.perf.report.Traceability;
import space.aliwassouf.ledgerdemo.perf.sample.Db;
import space.aliwassouf.ledgerdemo.perf.scenario.Scale;
import space.aliwassouf.ledgerdemo.perf.scenario.Scenario;
import space.aliwassouf.ledgerdemo.perf.scenario.ScenarioCatalog;
import space.aliwassouf.ledgerdemo.perf.util.Json;
import space.aliwassouf.ledgerdemo.perf.util.Sh;
import space.aliwassouf.ledgerdemo.perf.util.Stats;

import java.io.InputStream;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TimeZone;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * perf-runner entry point.
 *
 * <pre>
 *   --scenarios S1,S7 | all     which scenarios (default S1)
 *   --scale smoke | full        (default smoke)
 *   --repeat N                  repetitions per scenario that produces numbers (default 1; use 3+ for results)
 *   --accept-baseline           store this run's numbers as the baseline of its version line
 *   --allow-stale               run even if library sources changed since install (report says STALE BUILD)
 *   --skip-build                don't rebuild the images
 *   --adapter NAME              the outbox library under test (default aliwassouf-starter; see OutboxAdapters)
 *   --outbox-version V          default: outbox.version from pom.xml
 *   --root DIR                  the test project (default: current directory)
 * </pre>
 * Exit code: 0 all PASS/WARN/INFO, 1 an invariant or expectation FAILed, 2 provenance checks failed.
 */
public final class Main {

    private Main() {
    }

    public static void main(String[] args) throws Exception {
        TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
        java.util.Locale.setDefault(java.util.Locale.ROOT);
        Map<String, String> opts = parse(args);
        Path root = Path.of(opts.getOrDefault("root", ".")).toAbsolutePath().normalize();
        Scale scale = Scale.parse(opts.getOrDefault("scale", "smoke"));
        int repeat = Integer.parseInt(opts.getOrDefault("repeat", "1"));
        boolean allowStale = opts.containsKey("allow-stale");
        boolean acceptBaseline = opts.containsKey("accept-baseline");
        String outboxVersion = opts.getOrDefault("outbox-version", pomOutboxVersion(root));
        OutboxAdapter adapter = OutboxAdapters.byName(opts.get("adapter"));
        List<String> ids = ScenarioCatalog.parse(opts.getOrDefault("scenarios", "S1"));
        String runId = DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss").withZone(ZoneOffset.UTC).format(Instant.now());
        Path out = root.resolve("perf-out/" + runId);
        Files.createDirectories(out);
        System.out.printf("perf-runner %s: scenarios %s, scale %s, repeat %d, adapter %s (%s), outbox %s%n", runId, ids,
                scale, repeat, adapter.name(), adapter.serviceModule(), outboxVersion);

        // ---- provenance (phase 0)
        BuildInfoVerifier provenance = new BuildInfoVerifier(root, outboxVersion, adapter.serviceModule(),
                adapter.has(Feature.PROVENANCE) ? null
                        : adapter.name() + " has no install record (scripts/install-library.sh is for outbox-spring-boot-starter)");
        provenance.verifyHostBuild();
        provenance.checks().forEach(c -> System.out.printf("  [%s] %s: %s%n", c.ok() ? "ok" : "FAIL", c.name(), c.detail()));
        if (!provenance.hostChecksPassed() && !(allowStale && provenance.onlyStale())) {
            System.err.println(provenance.stale() && provenance.onlyStale()
                    ? "library sources changed since install, run scripts/install-library.sh (or pass --allow-stale)"
                    : "provenance checks failed: run scripts/install-library.sh, then scripts/perf.sh");
            Json.writeFile(out.resolve("results.json"), Map.of("runId", runId, "provenance", provenance.report(allowStale),
                    "adapter", adapterReport(adapter), "error", "provenance checks failed"));
            System.exit(2);
        }

        ComposeCluster cluster = new ComposeCluster(root);
        cluster.baseEnv(Map.of("SUT_MODULE", adapter.serviceModule()));
        boolean needsCompose = ids.stream().anyMatch(id -> ScenarioCatalog.load(root, id, scale).where.contains("C")
                || id.equals("S16"));
        if (needsCompose && !opts.containsKey("skip-build")) {
            System.out.println("== docker compose build (runtime-only images, host-built jars)");
            cluster.configure(Map.of(), null);
            cluster.build(ids.stream().anyMatch(id -> ScenarioCatalog.load(root, id, scale).topology.skewed > 0));
        }
        if (needsCompose) {
            provenance.verifyImage(ComposeCluster.SERVICE_IMAGE);
            BuildInfoVerifier.Check imageCheck = provenance.checks().get(provenance.checks().size() - 1);
            System.out.printf("  [%s] %s: %s%n", imageCheck.ok() ? "ok" : "FAIL", imageCheck.name(), imageCheck.detail());
        }
        Map<String, Object> environment = environment(root, scale, repeat);
        int vmCpus = ((Number) environment.getOrDefault("dockerCpus", 1)).intValue();

        Map<String, Object> expectations = loadExpectations(root);
        List<Map<String, Object>> scenarioResults = new ArrayList<>();
        Verdict overall = Verdict.PASS;
        for (String id : ids) {
            Scenario scenario = ScenarioCatalog.load(root, id, scale);
            System.out.printf("%n== %s %s%n", scenario.id, scenario.name);
            String unsupported = unsupportedScenario(adapter, scenario);
            Map<String, Object> result = unsupported != null ? skippedScenario(scenario, outboxVersion, unsupported)
                    : id.equals("S16")
                    ? new ReleaseComparison(root, adapter, scale, repeat, out, cluster, vmCpus, expectations).run(scenario)
                    : runScenario(root, adapter, scenario, scale, repeat, out, cluster, outboxVersion, vmCpus,
                    expectations, null);
            scenarioResults.add(result);
            overall = Verdict.worst(overall, Verdict.valueOf(String.valueOf(result.get("verdict"))));
            System.out.printf("== %s: %s%n", id, result.get("verdict"));
            if (acceptBaseline) {
                acceptBaseline(root, outboxVersion, result, runId);
            }
            writeResults(out, runId, scale, repeat, outboxVersion, adapter, provenance, allowStale, environment,
                    scenarioResults);
        }

        Map<String, Object> results = writeResults(out, runId, scale, repeat, outboxVersion, adapter, provenance,
                allowStale, environment, scenarioResults);
        Path report = ReportWriter.writeInto(out, results);
        System.out.printf("%nOverall: %s%nReport: %s%n", overall, report);
        Files.writeString(root.resolve("perf-out/latest"), out.toString(), StandardCharsets.UTF_8);
        System.exit(overall == Verdict.FAIL ? 1 : 0);
    }

    /** Why this adapter can't run the scenario at all (a feature its setup needs), or null. */
    static String unsupportedScenario(OutboxAdapter adapter, Scenario scenario) {
        List<String> missing = new ArrayList<>();
        for (String f : scenario.requiredFeatures()) {
            Feature feature = Feature.valueOf(f);
            if (!adapter.has(feature)) {
                missing.add(f + " (" + feature.meaning() + ")");
            }
        }
        boolean compose = scenario.where.contains("C");
        if (!compose && !adapter.embedded()) {
            missing.add("perf-embedded, which runs only outbox-spring-boot-starter");
        }
        return missing.isEmpty() ? null : adapter.name() + " lacks " + String.join(", ", missing);
    }

    static Map<String, Object> skippedScenario(Scenario scenario, String outboxVersion, String why) {
        System.out.println("  -- SKIP: " + why);
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("id", scenario.id);
        result.put("name", scenario.name);
        result.put("proves", scenario.proves);
        result.put("findings", scenario.findings);
        result.put("where", scenario.where);
        result.put("outboxVersion", outboxVersion);
        result.put("invariantsChecked", scenario.invariants);
        result.put("variants", List.of());
        result.put("skipped", why);
        result.put("verdict", Verdict.SKIP.name());
        return result;
    }

    /** Runs every variant and repetition of one scenario and scores it. */
    static Map<String, Object> runScenario(Path root, OutboxAdapter adapter, Scenario scenario, Scale scale, int repeat,
            Path out, ComposeCluster cluster, String outboxVersion, int vmCpus, Map<String, Object> expectations,
            String label) throws Exception {
        String sid = label == null ? scenario.id : label;
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("id", sid);
        result.put("adapter", adapter.name());
        result.put("name", scenario.name);
        result.put("proves", scenario.proves);
        result.put("findings", scenario.findings);
        result.put("where", scenario.where);
        result.put("outboxVersion", outboxVersion);
        result.put("invariantsChecked", scenario.invariants);
        result.put("yaml", scenarioYaml(root, scenario.id));
        result.put("audit", scenario.audit);
        if (scenario.scaleNote != null) {
            result.put("scaleNote", scenario.scaleNote);
        }
        List<Map<String, Object>> variants = new ArrayList<>();
        int reps = scenario.consumerOnly != null || scenario.variants.size() > 3 ? Math.max(1, Math.min(repeat, 3)) : repeat;

        List<Scenario.Variant> list = scenario.variants.isEmpty() ? java.util.Collections.singletonList(null)
                : scenario.variants;
        for (String mode : scenario.where) {
            if (mode.equals("E") && !adapter.embedded()) {
                System.out.println("  -- mode E skipped: perf-embedded runs only outbox-spring-boot-starter");
                continue;
            }
            for (Scenario.Variant variant : list) {
                if (variant != null && variant.where != null && !variant.where.contains(mode)) {
                    continue;
                }
                String vname = (variant == null ? "default" : variant.name) + (scenario.where.size() > 1 ? " [" + mode + "]" : "");
                List<Map<String, Object>> repResults = new ArrayList<>();
                for (int rep = 1; rep <= reps; rep++) {
                    // Scenario objects are mutated by variants (load overrides): reload per repetition.
                    Scenario fresh = ScenarioCatalog.load(root, scenario.id, scale);
                    Scenario.Variant v = variant == null ? null : fresh.variants.get(scenario.variants.indexOf(variant));
                    Path dir = out.resolve(sid.replace('/', '_') + "/" + slug(vname) + "/rep-" + rep);
                    System.out.printf("-- %s / %s / rep %d of %d (%s)%n", sid, vname, rep, reps, mode);
                    Map<String, Object> r;
                    try {
                        r = mode.equals("E") ? new EmbeddedLauncher(root, scale, dir).run(fresh, v, rep)
                                : new ComposeScenarioRun(cluster, adapter, fresh, v, dir, outboxVersion, vmCpus).run();
                    } catch (Exception e) {
                        e.printStackTrace();
                        r = new LinkedHashMap<>();
                        r.put("error", e.toString());
                        r.put("metrics", Map.of());
                        r.put("invariants", Map.of());
                    }
                    r.put("rep", rep);
                    if (variant != null && (!variant.expectFail.isEmpty() || !variant.mayFail.isEmpty())) {
                        expectedFailures(r, variant.expectFail, variant.mayFail);
                    }
                    if (rep > 1) {
                        // keep the heavy parts (series, trace replay) of the first repetition only
                        r.keySet().retainAll(List.of("rep", "metrics", "model", "invariants", "error", "variant", "replicas"));
                    }
                    Json.writeFile(dir.resolve("result.json"), r);
                    repResults.add(r);
                }
                Map<String, Object> vr = new LinkedHashMap<>();
                vr.put("name", vname);
                vr.put("mode", mode);
                vr.put("variant", variant == null ? null : variant.name);
                if (variant != null && !variant.expectFail.isEmpty()) {
                    vr.put("expectFail", variant.expectFail);
                }
                vr.put("reps", repResults);
                vr.put("summary", summarize(repResults));
                variants.add(vr);
            }
        }
        crossVariantMetrics(variants);

        @SuppressWarnings("unchecked")
        Map<String, Object> spec = (Map<String, Object>) expectations.get(scenario.id);
        Map<String, Object> baselines = loadBaseline(root, outboxVersion, sid);
        Verdict verdict = Verdict.PASS;
        for (Map<String, Object> vr : variants) {
            @SuppressWarnings("unchecked")
            Map<String, Object> summary = (Map<String, Object>) vr.get("summary");
            Map<String, Object> values = new LinkedHashMap<>();
            values.putAll((Map<String, Object>) summary.get("model"));
            values.putAll((Map<String, Object>) summary.get("values"));
            boolean overloaded = Boolean.TRUE.equals(summary.get("overloaded"));
            Map<String, Object> scoped = scopedSpec(spec, String.valueOf(vr.get("variant")), String.valueOf(vr.get("mode")));
            Map<String, Object> baseline = baselines == null ? null
                    : (Map<String, Object>) ((Map<String, Object>) baselines.getOrDefault("variants", Map.of())).get(vr.get("name"));
            List<Map<String, Object>> scored = ExpectationEvaluator.evaluate(scoped, values, baseline, overloaded);
            vr.put("expectations", scored);
            Verdict v = Verdict.valueOf(String.valueOf(summary.get("invariantVerdict")));
            for (Map<String, Object> s : scored) {
                Verdict e = Verdict.valueOf(String.valueOf(s.get("verdict")));
                if (e == Verdict.FAIL || e == Verdict.WARN) {
                    v = Verdict.worst(v, e);
                }
            }
            if (repResults(vr).stream().anyMatch(r -> r.containsKey("error"))) {
                v = Verdict.FAIL;
            }
            vr.put("verdict", v.name());
            verdict = Verdict.worst(verdict, v);
        }
        result.put("variants", variants);
        result.put("verdict", verdict.name());
        return result;
    }

    /**
     * Expected-fail control (S19): the variant induces the violation on purpose. An invariant listed
     * in expectFail that FAILs proves the check and is turned into PASS ("detected"); one that PASSes
     * means the check missed the violation, and is turned into FAIL.
     */
    @SuppressWarnings("unchecked")
    static void expectedFailures(Map<String, Object> rep, List<String> expectFail, List<String> mayFail) {
        Map<String, Object> inv = (Map<String, Object>) rep.getOrDefault("invariants", Map.of());
        for (String id : mayFail) {
            Map<String, Object> r = (Map<String, Object>) inv.get(id);
            if (r != null && "FAIL".equals(r.get("status"))) {
                r.put("status", Verdict.INFO.name());
                r.put("statusAsChecked", "FAIL");
                r.put("note", "control variant: a consequence of the induced fault, allowed here");
            }
        }
        for (String id : expectFail) {
            Map<String, Object> r = (Map<String, Object>) inv.get(id);
            if (r == null) {
                continue;
            }
            String status = String.valueOf(r.get("status"));
            r.put("expectedFail", true);
            r.put("statusAsChecked", status);
            if (status.equals("FAIL")) {
                r.put("status", Verdict.PASS.name());
                r.put("note", "expected-fail control: the induced violation was detected (" + r.get("violations")
                        + " violations), as it must be");
            } else {
                r.put("status", Verdict.FAIL.name());
                r.put("note", "expected-fail control: this invariant had to FAIL here (the violation is induced on "
                        + "purpose) but was " + status + ": the check did not detect it");
            }
        }
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> repResults(Map<String, Object> vr) {
        return (List<Map<String, Object>>) vr.get("reps");
    }

    /** Expectation entries can be limited to one variant ({@code variant:}) or mode ({@code mode:}). */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> scopedSpec(Map<String, Object> spec, String variant, String mode) {
        if (spec == null) {
            return null;
        }
        Map<String, Object> scoped = new LinkedHashMap<>();
        for (Map.Entry<String, Object> e : spec.entrySet()) {
            if (e.getValue() instanceof Map<?, ?> m) {
                Object v = m.get("variant");
                Object md = m.get("mode");
                if ((v == null || String.valueOf(v).equals(variant)) && (md == null || String.valueOf(md).equals(mode))) {
                    scoped.put(e.getKey(), e.getValue());
                }
            }
        }
        return scoped;
    }

    /** Median, min and max over repetitions; worst invariant verdict; noisy if CV above 10%. */
    @SuppressWarnings("unchecked")
    static Map<String, Object> summarize(List<Map<String, Object>> reps) {
        Map<String, List<Double>> values = new TreeMap<>();
        Map<String, Object> model = new LinkedHashMap<>();
        boolean overloaded = false;
        Map<String, String> invariantStatus = new LinkedHashMap<>();
        for (Map<String, Object> r : reps) {
            Map<String, Object> metrics = (Map<String, Object>) r.getOrDefault("metrics", Map.of());
            metrics.forEach((k, v) -> {
                if (v instanceof Number n && !Double.isNaN(n.doubleValue())) {
                    values.computeIfAbsent(k, x -> new ArrayList<>()).add(n.doubleValue());
                }
            });
            overloaded |= Boolean.TRUE.equals(metrics.get("machine_overloaded"));
            if (model.isEmpty() && r.get("model") instanceof Map<?, ?> m) {
                model.putAll((Map<String, Object>) m);
            }
            Map<String, Object> inv = (Map<String, Object>) r.getOrDefault("invariants", Map.of());
            inv.forEach((id, o) -> {
                String status = String.valueOf(((Map<String, Object>) o).get("status"));
                invariantStatus.merge(id, status, (a, b) -> Verdict.worst(Verdict.valueOf(a), Verdict.valueOf(b)).name());
            });
        }
        Map<String, Object> medians = new LinkedHashMap<>();
        Map<String, Object> spread = new LinkedHashMap<>();
        List<String> noisy = new ArrayList<>();
        values.forEach((k, list) -> {
            medians.put(k, Stats.round(Stats.median(list), 4));
            spread.put(k, List.of(list.stream().mapToDouble(Double::doubleValue).min().orElse(0),
                    list.stream().mapToDouble(Double::doubleValue).max().orElse(0)));
            if (list.size() >= 2 && Stats.cv(list) > 0.10 && (k.contains("rate") || k.contains("latency") || k.contains("throughput"))) {
                noisy.add(k);
            }
        });
        Verdict inv = Verdict.PASS;
        for (String s : invariantStatus.values()) {
            if (s.equals("FAIL")) {
                inv = Verdict.FAIL;
            }
        }
        Map<String, Object> s = new LinkedHashMap<>();
        s.put("values", medians);
        s.put("spread", spread);
        s.put("noisy", noisy);
        s.put("model", model);
        s.put("overloaded", overloaded);
        s.put("invariants", invariantStatus);
        s.put("invariantVerdict", inv.name());
        s.put("repetitions", reps.size());
        return s;
    }

    /** S2: scaling efficiency rate(n) / (n x rate(1)), from each variant's best sustained rate. */
    @SuppressWarnings("unchecked")
    private static void crossVariantMetrics(List<Map<String, Object>> variants) {
        Map<Integer, Double> byReplicas = new TreeMap<>();
        for (Map<String, Object> vr : variants) {
            Map<String, Object> summary = (Map<String, Object>) vr.get("summary");
            Map<String, Object> values = (Map<String, Object>) summary.get("values");
            Object replicas = repResults(vr).isEmpty() ? null : repResults(vr).get(0).get("replicas");
            Object rate = values.containsKey("throughput_max") ? values.get("throughput_max") : values.get("throughput_saturated");
            if (replicas instanceof Number n && rate instanceof Number r && vr.get("variant") != null
                    && String.valueOf(vr.get("variant")).startsWith("replicas=")) {
                byReplicas.put(n.intValue(), r.doubleValue());
            }
        }
        Double one = byReplicas.get(1);
        if (one == null || one == 0) {
            return;
        }
        for (Map<String, Object> vr : variants) {
            Map<String, Object> values = (Map<String, Object>) ((Map<String, Object>) vr.get("summary")).get("values");
            byReplicas.forEach((n, rate) -> values.put("scaling_efficiency_" + n, Stats.round(rate / (n * one), 3)));
        }
    }

    // ------------------------------------------------------------------ results, baselines

    static Map<String, Object> writeResults(Path out, String runId, Scale scale, int repeat, String outboxVersion,
            OutboxAdapter adapter, BuildInfoVerifier provenance, boolean allowStale, Map<String, Object> environment,
            List<Map<String, Object>> scenarios) {
        Map<String, Object> results = new LinkedHashMap<>();
        results.put("runId", runId);
        results.put("generatedAt", Instant.now().toString());
        results.put("scale", scale.name().toLowerCase());
        results.put("repeat", repeat);
        results.put("outboxVersion", outboxVersion);
        results.put("adapter", adapterReport(adapter));
        results.put("skips", skipList(scenarios));
        results.put("provenance", provenance.report(allowStale));
        results.put("environment", environment);
        results.put("scenarios", scenarios);
        results.put("traceability", Traceability.table(scenarios));
        Json.writeFile(out.resolve("results.json"), results);
        return results;
    }

    /** The library under test and what it claims, for the top of the report (plan step 5). */
    static Map<String, Object> adapterReport(OutboxAdapter adapter) {
        Map<String, Object> a = new LinkedHashMap<>();
        a.put("name", adapter.name());
        a.put("library", adapter.library());
        a.put("module", adapter.serviceModule());
        List<Map<String, Object>> features = new ArrayList<>();
        for (Feature f : Feature.values()) {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("feature", f.name());
            m.put("meaning", f.meaning());
            m.put("claimed", adapter.has(f));
            m.put("invariants", f.invariants());
            features.add(m);
        }
        a.put("features", features);
        List<String> notGraded = new ArrayList<>();
        for (String id : InvariantChecker.NAMES.keySet()) {
            String why = InvariantChecker.unsupportedReason(adapter, id);
            if (why != null) {
                notGraded.add(id + ": " + why);
            }
        }
        a.put("notGraded", notGraded);
        return a;
    }

    /** Every SKIP of the run with its reason: whole scenarios, and invariants per scenario and variant. */
    @SuppressWarnings("unchecked")
    static List<Map<String, Object>> skipList(List<Map<String, Object>> scenarios) {
        List<Map<String, Object>> skips = new ArrayList<>();
        for (Map<String, Object> sc : scenarios) {
            if (sc.get("skipped") != null) {
                skips.add(Map.of("scenario", String.valueOf(sc.get("id")), "what", "whole scenario",
                        "why", String.valueOf(sc.get("skipped"))));
                continue;
            }
            // One line per invariant and reason; the variants (and modes) it applies to are listed together.
            Map<String, List<String>> variantsBySkip = new LinkedHashMap<>();
            for (Map<String, Object> vr : (List<Map<String, Object>>) sc.getOrDefault("variants", List.of())) {
                String variant = String.valueOf(vr.getOrDefault("name", "default"));
                for (Map<String, Object> rep : (List<Map<String, Object>>) vr.getOrDefault("reps", List.of())) {
                    Map<String, Object> inv = (Map<String, Object>) rep.getOrDefault("invariants", Map.of());
                    inv.forEach((id, o) -> {
                        Map<String, Object> r = (Map<String, Object>) o;
                        if (r != null && "SKIP".equals(r.get("status"))) {
                            List<String> vs = variantsBySkip.computeIfAbsent(id + "|" + r.get("detail"), k -> new ArrayList<>());
                            if (!vs.contains(variant)) {
                                vs.add(variant);
                            }
                        }
                    });
                }
            }
            variantsBySkip.forEach((key, vs) -> skips.add(Map.of("scenario", String.valueOf(sc.get("id")),
                    "what", key.substring(0, key.indexOf('|')), "variants", String.join(", ", vs),
                    "why", key.substring(key.indexOf('|') + 1))));
        }
        return skips;
    }

    static String versionLine(String version) {
        Matcher m = Pattern.compile("^(\\d+\\.\\d+)").matcher(version);
        return m.find() ? m.group(1) : version;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> loadBaseline(Path root, String version, String scenarioId) {
        Path file = root.resolve("perf-baselines/" + versionLine(version) + "/" + scenarioId.replace('/', '_') + ".json");
        return Files.exists(file) ? Json.readMap(file) : null;
    }

    @SuppressWarnings("unchecked")
    private static void acceptBaseline(Path root, String version, Map<String, Object> result, String runId) {
        Map<String, Object> baseline = new LinkedHashMap<>();
        baseline.put("runId", runId);
        baseline.put("acceptedAt", Instant.now().toString());
        baseline.put("outboxVersion", version);
        Map<String, Object> variants = new LinkedHashMap<>();
        for (Map<String, Object> vr : (List<Map<String, Object>>) result.get("variants")) {
            variants.put(String.valueOf(vr.get("name")), Map.of("values",
                    ((Map<String, Object>) vr.get("summary")).get("values")));
        }
        baseline.put("variants", variants);
        Path file = root.resolve("perf-baselines/" + versionLine(version) + "/" + String.valueOf(result.get("id"))
                .replace('/', '_') + ".json");
        Json.writeFile(file, baseline);
        System.out.println("  baseline accepted: " + file);
    }

    // ------------------------------------------------------------------ environment

    static Map<String, Object> environment(Path root, Scale scale, int repeat) {
        Map<String, Object> env = new LinkedHashMap<>();
        var os = (com.sun.management.OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();
        env.put("hostCpus", Runtime.getRuntime().availableProcessors());
        env.put("hostMemoryGb", Stats.round(os.getTotalMemorySize() / 1e9, 1));
        env.put("os", System.getProperty("os.name") + " " + System.getProperty("os.version") + " " + System.getProperty("os.arch"));
        env.put("runnerJava", System.getProperty("java.version"));
        Sh.Result info = Sh.run(root.toFile(), null, 30, List.of("docker", "info", "--format",
                "{{.NCPU}} {{.MemTotal}} {{.ServerVersion}} {{.OperatingSystem}}"));
        String[] parts = info.out().trim().split(" ", 4);
        if (parts.length >= 3) {
            env.put("dockerCpus", Integer.parseInt(parts[0]));
            env.put("dockerMemoryGb", Stats.round(Long.parseLong(parts[1]) / 1e9, 1));
            env.put("dockerVersion", parts[2]);
            env.put("dockerOs", parts.length > 3 ? parts[3] : "");
        }
        try {
            String compose = Files.readString(root.resolve("docker-compose.yml"));
            List<String> images = new ArrayList<>();
            Matcher m = Pattern.compile("image:\\s*(\\S+)").matcher(compose);
            while (m.find()) {
                if (!images.contains(m.group(1))) {
                    images.add(m.group(1));
                }
            }
            images.add("eclipse-temurin:21.0.5_11-jre-alpine (ledger-service, ledger-consumer)");
            env.put("images", images);
            Map<String, String> limits = new LinkedHashMap<>();
            limits.put("postgres", "cpus ${PG_CPUS:-1.5}, mem 1g");
            limits.put("kafka", "cpus 1, mem 1g (heap 512m)");
            limits.put("ledger-service (each)", "cpus ${SVC_CPUS:-0.5}, mem ${SVC_MEM:-448m}");
            limits.put("ledger-consumer", "cpus 1, mem 768m");
            limits.put("nginx", "cpus 0.25, mem 128m");
            limits.put("toxiproxy", "cpus ${TOXIPROXY_CPUS:-0.35}, mem 128m (all Postgres and Kafka traffic of the replicas)");
            env.put("limits", limits);
        } catch (Exception ignored) {
            // optional
        }
        env.put("postgresSettings", "max_connections=300, shared_buffers=256MB, pg_stat_statements, data on tmpfs");
        env.put("kafka", "apache/kafka:3.8.0, single KRaft node, topic account-events with 12 partitions");
        env.put("producer", "acks=all, enable.idempotence=true, max.in.flight=5, request.timeout.ms=2000, "
                + "delivery.timeout.ms=4000 < send wait 5s < handler-timeout 8s (T5)");
        env.put("jvm", "-XX:+UseZGC -XX:MaxRAMPercentage=70 -XX:StartFlightRecording=settings=profile");
        env.put("scale", scale.name().toLowerCase() + (scale == Scale.SMOKE
                ? " (smoke: replicas capped at " + Scale.SMOKE_MAX_REPLICAS + ")" : ""));
        env.put("repetitions", repeat);
        env.put("seeds", "load.seed per scenario (default 42), accounts from the same seed");
        return env;
    }

    @SuppressWarnings("unchecked")
    static Map<String, Object> loadExpectations(Path root) throws Exception {
        Path override = root.resolve("perf-runner/expectations.yaml");
        try (InputStream in = Files.exists(override) ? Files.newInputStream(override)
                : Main.class.getResourceAsStream("/expectations.yaml")) {
            return in == null ? Map.of() : Json.yaml(in, Map.class);
        }
    }

    static String scenarioYaml(Path root, String id) {
        try (InputStream in = Main.class.getResourceAsStream("/scenarios/" + id + ".yaml")) {
            Path override = root.resolve("perf-runner/scenarios-extra/" + id + ".yaml");
            if (Files.exists(override)) {
                return Files.readString(override);
            }
            return in == null ? "" : new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (Exception e) {
            return "";
        }
    }

    static String pomOutboxVersion(Path root) {
        try {
            Matcher m = Pattern.compile("<outbox.version>([^<]+)</outbox.version>").matcher(Files.readString(root.resolve("pom.xml")));
            return m.find() ? m.group(1).trim() : "1.1.0-SNAPSHOT";
        } catch (Exception e) {
            return "1.1.0-SNAPSHOT";
        }
    }

    static String slug(String s) {
        return s.replaceAll("[^A-Za-z0-9=._-]+", "_");
    }

    private static Map<String, String> parse(String[] args) {
        Map<String, String> opts = new LinkedHashMap<>();
        for (int i = 0; i < args.length; i++) {
            String a = args[i];
            if (!a.startsWith("--")) {
                continue;
            }
            String key = a.substring(2);
            if (key.contains("=")) {
                opts.put(key.substring(0, key.indexOf('=')), key.substring(key.indexOf('=') + 1));
            } else if (i + 1 < args.length && !args[i + 1].startsWith("--")) {
                opts.put(key, args[++i]);
            } else {
                opts.put(key, "true");
            }
        }
        return opts;
    }

    /** Postgres version for the environment section (best effort, stack may be down). */
    static String postgresVersion() {
        try (Connection c = Db.connect(Db.LEDGER)) {
            return String.valueOf(Db.query(c, "select version() as v").get(0).get("v"));
        } catch (Exception e) {
            return "n/a";
        }
    }
}
