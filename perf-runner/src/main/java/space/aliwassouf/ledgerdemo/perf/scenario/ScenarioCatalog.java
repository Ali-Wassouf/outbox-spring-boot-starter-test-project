package space.aliwassouf.ledgerdemo.perf.scenario;

import space.aliwassouf.ledgerdemo.perf.util.Json;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/**
 * Loads {@code scenarios/S*.yaml}. A file in {@code <root>/perf-runner/scenarios-extra/} with the
 * same id replaces the bundled one, so a scenario can be added or tuned without a rebuild.
 */
public final class ScenarioCatalog {

    public static final List<String> ALL = List.of("S0", "S1", "S2", "S3", "S4", "S5", "S6", "S7", "S8", "S9",
            "S10", "S11", "S12", "S13", "S14", "S15", "S19", "S23", "S25", "S26");

    private ScenarioCatalog() {
    }

    public static Scenario load(Path root, String id, Scale scale) {
        Path override = root.resolve("perf-runner/scenarios-extra/" + id + ".yaml");
        try (InputStream in = Files.exists(override) ? Files.newInputStream(override)
                : ScenarioCatalog.class.getResourceAsStream("/scenarios/" + id + ".yaml")) {
            if (in == null) {
                throw new IllegalArgumentException("Unknown scenario " + id);
            }
            Scenario scenario = Json.yaml(in, Scenario.class);
            if (scenario.id == null) {
                scenario.id = id;
            }
            return scale.apply(scenario);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public static List<String> parse(String spec) {
        if (spec == null || spec.equalsIgnoreCase("all")) {
            return ALL;
        }
        List<String> ids = new ArrayList<>();
        for (String s : spec.split(",")) {
            if (!s.isBlank()) {
                ids.add(s.trim().toUpperCase());
            }
        }
        return ids;
    }
}
