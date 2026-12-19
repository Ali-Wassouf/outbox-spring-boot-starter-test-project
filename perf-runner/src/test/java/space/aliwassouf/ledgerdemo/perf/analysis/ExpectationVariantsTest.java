package space.aliwassouf.ledgerdemo.perf.analysis;

import org.junit.jupiter.api.Test;
import space.aliwassouf.ledgerdemo.perf.util.Json;

import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * An expectation scoped to a variant ({@code variant:} in expectations.yaml) is silently skipped
 * when no variant has that name, so a typo would drop the check without a sign. Every such name
 * must be one of its scenario's variants.
 */
class ExpectationVariantsTest {

    @Test
    @SuppressWarnings("unchecked")
    void everyVariantNamedByAnExpectationExistsInItsScenario() throws Exception {
        Map<String, Object> all;
        try (InputStream in = getClass().getResourceAsStream("/expectations.yaml")) {
            all = Json.yaml(in, Map.class);
        }
        List<String> missing = new ArrayList<>();
        int scoped = 0;
        for (Map.Entry<String, Object> scenario : all.entrySet()) {
            if (!(scenario.getValue() instanceof Map<?, ?> spec)) {
                continue;
            }
            List<String> variants = variantsOf(scenario.getKey());
            for (Map.Entry<?, ?> e : spec.entrySet()) {
                if (e.getValue() instanceof Map<?, ?> m && m.get("variant") != null) {
                    scoped++;
                    if (!variants.contains(String.valueOf(m.get("variant")))) {
                        missing.add(scenario.getKey() + "." + e.getKey() + " -> " + m.get("variant"));
                    }
                }
            }
        }
        assertThat(scoped).as("S26 scopes its expectations to its variants").isGreaterThanOrEqualTo(6);
        assertThat(missing).isEmpty();
    }

    @SuppressWarnings("unchecked")
    private List<String> variantsOf(String scenarioId) throws Exception {
        try (InputStream in = getClass().getResourceAsStream("/scenarios/" + scenarioId + ".yaml")) {
            if (in == null) {
                return List.of();
            }
            Map<String, Object> scenario = Json.yaml(in, Map.class);
            List<String> names = new ArrayList<>();
            for (Object v : (List<Object>) scenario.getOrDefault("variants", List.of())) {
                names.add(String.valueOf(((Map<String, Object>) v).get("name")));
            }
            return names;
        }
    }
}
