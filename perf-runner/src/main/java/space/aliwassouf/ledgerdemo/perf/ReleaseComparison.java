package space.aliwassouf.ledgerdemo.perf;

import space.aliwassouf.ledgerdemo.perf.adapter.OutboxAdapter;
import space.aliwassouf.ledgerdemo.perf.analysis.Verdict;
import space.aliwassouf.ledgerdemo.perf.cluster.ComposeCluster;
import space.aliwassouf.ledgerdemo.perf.scenario.Scale;
import space.aliwassouf.ledgerdemo.perf.scenario.Scenario;
import space.aliwassouf.ledgerdemo.perf.scenario.ScenarioCatalog;
import space.aliwassouf.ledgerdemo.perf.util.Sh;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * S16: repeats some scenarios once per outbox version (the release, then the SNAPSHOT) so the
 * fixes' effect is shown side by side. Each version needs its own service build, since the jars are
 * built on the host against that version. If a version can't be built against this project (an API
 * this project uses doesn't exist there), that is reported rather than hidden.
 */
final class ReleaseComparison {

    private final Path root;
    private final OutboxAdapter adapter;
    private final Scale scale;
    private final int repeat;
    private final Path out;
    private final ComposeCluster cluster;
    private final int vmCpus;
    private final Map<String, Object> expectations;

    ReleaseComparison(Path root, OutboxAdapter adapter, Scale scale, int repeat, Path out, ComposeCluster cluster,
            int vmCpus, Map<String, Object> expectations) {
        this.root = root;
        this.adapter = adapter;
        this.scale = scale;
        this.repeat = repeat;
        this.out = out;
        this.cluster = cluster;
        this.vmCpus = vmCpus;
        this.expectations = expectations;
    }

    Map<String, Object> run(Scenario s16) throws Exception {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("id", s16.id);
        result.put("name", s16.name);
        result.put("proves", s16.proves);
        result.put("findings", s16.findings);
        result.put("where", s16.where);
        result.put("yaml", Main.scenarioYaml(root, s16.id));
        List<Map<String, Object>> comparison = new ArrayList<>();
        List<Map<String, Object>> variants = new ArrayList<>();
        Verdict verdict = Verdict.PASS;
        String current = Main.pomOutboxVersion(root);
        try {
            for (String version : s16.outboxVersions) {
                Map<String, Object> entry = new LinkedHashMap<>();
                entry.put("version", version);
                System.out.println("== S16: building the services against outbox " + version);
                Sh.Result build = Sh.run(root.toFile(), null, 900, List.of("mvn", "-q", "-B", "-DskipTests",
                        "-Doutbox.version=" + version, "-P", adapter.buildProfile(), "-pl", adapter.serviceModule() + ",ledger-consumer", "-am", "package"));
                if (!build.ok()) {
                    entry.put("buildable", false);
                    entry.put("error", "this project does not compile against outbox " + version
                            + " (it uses APIs added after that release, e.g. OutboxEventMetadata.aggregateVersion()); "
                            + "compile output: " + tail(build.out() + build.err()));
                    comparison.add(entry);
                    System.out.println("   not buildable against " + version + ": reported in S16");
                    continue;
                }
                entry.put("buildable", true);
                cluster.configure(Map.of(), null);
                cluster.build();
                List<Map<String, Object>> runs = new ArrayList<>();
                for (String id : s16.repeatScenarios) {
                    Scenario scenario = ScenarioCatalog.load(root, id, scale);
                    Map<String, Object> r = Main.runScenario(root, adapter, scenario, scale, repeat, out, cluster, version, vmCpus,
                            expectations, "S16/" + version + "/" + id);
                    runs.add(r);
                    for (Object v : (List<?>) r.get("variants")) {
                        @SuppressWarnings("unchecked")
                        Map<String, Object> vr = new LinkedHashMap<>((Map<String, Object>) v);
                        vr.put("name", version + " / " + id + " / " + vr.get("name"));
                        variants.add(vr);
                    }
                    if (version.equals(current)) {
                        verdict = Verdict.worst(verdict, Verdict.valueOf(String.valueOf(r.get("verdict"))));
                    }
                }
                entry.put("runs", runs.stream().map(r -> Map.of("id", r.get("id"), "verdict", r.get("verdict"))).toList());
                comparison.add(entry);
            }
        } finally {
            System.out.println("== S16: rebuilding the services against " + current);
            Sh.run(root.toFile(), null, 900, List.of("mvn", "-q", "-B", "-DskipTests",
                    "-P", adapter.buildProfile(), "-pl", adapter.serviceModule() + ",ledger-consumer", "-am", "package"));
            cluster.configure(Map.of(), null);
            cluster.build();
        }
        result.put("comparison", comparison);
        result.put("variants", variants);
        result.put("verdict", verdict.name());
        result.put("note", "Only the current version's verdicts decide S16; failures on the release are the expected "
                + "evidence that the fixes matter.");
        return result;
    }

    private static String tail(String s) {
        String[] lines = s.split("\n");
        StringBuilder sb = new StringBuilder();
        for (int i = Math.max(0, lines.length - 6); i < lines.length; i++) {
            sb.append(lines[i]).append(' ');
        }
        return sb.toString().trim();
    }
}
