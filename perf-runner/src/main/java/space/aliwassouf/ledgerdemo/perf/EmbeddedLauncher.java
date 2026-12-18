package space.aliwassouf.ledgerdemo.perf;

import space.aliwassouf.ledgerdemo.perf.scenario.Scale;
import space.aliwassouf.ledgerdemo.perf.scenario.Scenario;
import space.aliwassouf.ledgerdemo.perf.util.Json;
import space.aliwassouf.ledgerdemo.perf.util.Sh;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Runs an E scenario in perf-embedded (phase 4): N relay instances in one JVM against a
 * Testcontainers Postgres, for checks that need exact timing (C4) and microsecond stage times.
 * It runs as its own JVM because it carries the outbox library and Spring, which the runner does not.
 */
final class EmbeddedLauncher {

    private final Path root;
    private final Scale scale;
    private final Path dir;

    EmbeddedLauncher(Path root, Scale scale, Path dir) {
        this.root = root;
        this.scale = scale;
        this.dir = dir;
    }

    Map<String, Object> run(Scenario scenario, Scenario.Variant variant, int rep) throws Exception {
        Files.createDirectories(dir);
        Path jar = root.resolve("perf-embedded/target/perf-embedded.jar");
        if (!Files.exists(jar)) {
            throw new IllegalStateException("perf-embedded/target/perf-embedded.jar missing: run mvn package");
        }
        List<String> cmd = new ArrayList<>(List.of("java", "-Xmx2g", "-Duser.timezone=UTC", "-jar", jar.toString(),
                "--scenario", scenario.id, "--scale", scale.name().toLowerCase(), "--out", dir.toString(),
                "--rep", String.valueOf(rep), "--root", root.toString()));
        if (variant != null) {
            cmd.addAll(List.of("--variant", variant.name));
        }
        int code = Sh.inherit(root.toFile(), null, cmd);
        Path result = dir.resolve("embedded-result.json");
        if (code != 0 || !Files.exists(result)) {
            throw new IllegalStateException("perf-embedded failed (exit " + code + ")");
        }
        Map<String, Object> r = new LinkedHashMap<>(Json.readMap(result));
        r.put("mode", "E");
        return r;
    }
}
