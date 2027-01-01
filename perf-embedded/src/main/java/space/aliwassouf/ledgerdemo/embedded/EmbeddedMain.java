package space.aliwassouf.ledgerdemo.embedded;

import space.aliwassouf.ledgerdemo.perf.scenario.Scale;
import space.aliwassouf.ledgerdemo.perf.scenario.Scenario;
import space.aliwassouf.ledgerdemo.perf.scenario.ScenarioCatalog;
import space.aliwassouf.ledgerdemo.perf.util.Json;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TimeZone;

/**
 * {@code java -jar perf-embedded.jar --scenario S9 --scale smoke --out DIR [--rep 1] [--root DIR] [--variant NAME]}.
 * Writes DIR/embedded-result.json in the runner's per-repetition format. The runner starts this
 * for scenarios marked E; it also runs on its own, the quickest way to try a library change.
 */
public final class EmbeddedMain {

    private EmbeddedMain() {
    }

    public static void main(String[] args) throws Exception {
        TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
        java.util.Locale.setDefault(java.util.Locale.ROOT);
        Map<String, String> opts = new LinkedHashMap<>();
        for (int i = 0; i + 1 < args.length; i += 2) {
            opts.put(args[i].replaceFirst("^--", ""), args[i + 1]);
        }
        Path root = Path.of(opts.getOrDefault("root", ".")).toAbsolutePath();
        Scale scale = Scale.parse(opts.getOrDefault("scale", "smoke"));
        Scenario scenario = ScenarioCatalog.load(root, opts.getOrDefault("scenario", "S1"), scale);
        Path out = Path.of(opts.getOrDefault("out", "perf-out/embedded")).toAbsolutePath();
        Files.createDirectories(out);
        Scenario.Variant variant = null;
        if (opts.containsKey("variant")) {
            for (Scenario.Variant v : scenario.variants) {
                if (v.name.equals(opts.get("variant"))) {
                    variant = v;
                }
            }
            if (variant == null) {
                throw new IllegalArgumentException("no variant '" + opts.get("variant") + "' in " + scenario.id);
            }
        }
        Map<String, Object> result = new EmbeddedRun(scenario, variant, out, root).run();
        Json.writeFile(out.resolve("embedded-result.json"), result);
        System.out.println("  [E] wrote " + out.resolve("embedded-result.json"));
        System.exit(0);
    }
}
