package space.aliwassouf.ledgerdemo.perf;

import org.junit.jupiter.api.Test;
import space.aliwassouf.ledgerdemo.perf.adapter.Feature;
import space.aliwassouf.ledgerdemo.perf.adapter.OutboxAdapters;
import space.aliwassouf.ledgerdemo.perf.adapter.TestAdapters;
import space.aliwassouf.ledgerdemo.perf.scenario.Scale;
import space.aliwassouf.ledgerdemo.perf.scenario.ScenarioCatalog;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class AdapterScenarioTest {

    private static final Path ROOT = Path.of("..").toAbsolutePath().normalize();

    @Test
    void aScenarioNeedingAFeatureTheLibraryLacksIsSkippedWithTheReason() {
        var s23 = ScenarioCatalog.load(ROOT, "S23", Scale.SMOKE);   // preload
        var s26 = ScenarioCatalog.load(ROOT, "S26", Scale.SMOKE);   // requeue fault
        var s7 = ScenarioCatalog.load(ROOT, "S7", Scale.SMOKE);
        var bare = TestAdapters.claiming();
        assertThat(Main.unsupportedScenario(bare, s23)).contains("PRELOAD");
        assertThat(Main.unsupportedScenario(bare, s26)).contains("REQUEUE");
        assertThat(Main.unsupportedScenario(bare, s7)).isNull();
        assertThat(Main.unsupportedScenario(TestAdapters.claiming(Feature.PRELOAD), s23)).isNull();
        for (String id : List.of("S1", "S7", "S13", "S16", "S19", "S23", "S25", "S26")) {
            assertThat(Main.unsupportedScenario(OutboxAdapters.defaultAdapter(), ScenarioCatalog.load(ROOT, id, Scale.SMOKE)))
                    .as(id).isNull();
        }
    }

    @Test
    void theReportNamesTheAdapterAndWhatItIsNotGradedOn() {
        Map<String, Object> starter = Main.adapterReport(OutboxAdapters.defaultAdapter());
        assertThat(starter.get("name")).isEqualTo("aliwassouf-starter");
        assertThat((List<?>) starter.get("notGraded")).isEmpty();

        Map<String, Object> bare = Main.adapterReport(TestAdapters.claiming(Feature.PER_AGGREGATE_ORDER));
        assertThat(String.valueOf(bare.get("notGraded"))).contains("C6: test-library does not claim ATTEMPTS")
                .doesNotContain("C3:");
    }

    @Test
    void theSkipListCollectsWholeScenariosAndSkippedInvariants() {
        Map<String, Object> skipped = Map.of("id", "S26", "skipped", "test-library lacks REQUEUE");
        Map<String, Object> rep = Map.of("invariants", Map.of("C4", Map.of("status", "SKIP", "detail", "needs exact timing"),
                "C1", Map.of("status", "PASS", "detail", "ok")));
        Map<String, Object> ran = Map.of("id", "S1", "variants", List.of(Map.of("name", "default [C]", "reps", List.of(rep)),
                Map.of("name", "default [E]", "reps", List.of(rep))));
        assertThat(Main.skipList(List.of(skipped, ran))).containsExactly(
                Map.of("scenario", "S26", "what", "whole scenario", "why", "test-library lacks REQUEUE"),
                Map.of("scenario", "S1", "what", "C4", "variants", "default [C], default [E]", "why", "needs exact timing"));
    }
}
