package space.aliwassouf.ledgerdemo.perf.scenario;

import org.junit.jupiter.api.Test;

import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

class ScaleTest {

    private static final Path NO_OVERRIDES = Path.of("does-not-exist");

    @Test
    void smokeCapsReplicasAtFourAndSaysSo() {
        Scenario s7 = ScenarioCatalog.load(NO_OVERRIDES, "S7", Scale.SMOKE);
        assertThat(s7.topology.replicas).isEqualTo(Scale.SMOKE_MAX_REPLICAS);
        assertThat(s7.scaleNote).isEqualTo("smoke: replicas capped at 4");
        Scenario s2 = ScenarioCatalog.load(NO_OVERRIDES, "S2", Scale.SMOKE);
        assertThat(s2.variants).allSatisfy(v -> assertThat(v.replicas).isLessThanOrEqualTo(4));
        Scenario s25 = ScenarioCatalog.load(NO_OVERRIDES, "S25", Scale.SMOKE);
        assertThat(s25.faults.get(0).sequence).allSatisfy(n -> assertThat(n).isLessThanOrEqualTo(4));
    }

    @Test
    void smokeDropsTheScaleStepsTheCapTurnsIntoRepeats() {
        // S25 asks for 3, 4, 5, 6, 5, 4, 3, 2; capped, 5, 6, 5 were all "4 -> 4 replicas"
        assertThat(ScenarioCatalog.load(NO_OVERRIDES, "S25", Scale.SMOKE).faults.get(0).sequence)
                .containsExactly(3, 4, 3, 2);
        assertThat(ScenarioCatalog.load(NO_OVERRIDES, "S25", Scale.FULL).faults.get(0).sequence)
                .containsExactly(3, 4, 5, 6, 5, 4, 3, 2);
    }

    @Test
    void smokeLeavesSmallTopologiesAloneAndFullUnchanged() {
        assertThat(ScenarioCatalog.load(NO_OVERRIDES, "S1", Scale.SMOKE).scaleNote).isNull();
        Scenario full = ScenarioCatalog.load(NO_OVERRIDES, "S7", Scale.FULL);
        assertThat(full.topology.replicas).isEqualTo(10);
        assertThat(full.scaleNote).isNull();
    }

    @Test
    void smokeKeepsTheDeepPreloadGroupsAccountCount() {
        Scenario s23 = ScenarioCatalog.load(NO_OVERRIDES, "S23", Scale.SMOKE);
        assertThat(s23.preload.groups.get(0).accounts).isEqualTo(10);
        assertThat(s23.preload.groups.get(0).rows).isEqualTo(20_000);
        assertThat(s23.preload.groups.get(1).accounts).isEqualTo(10_000);
        assertThat(s23.topology.replicas).isEqualTo(4);
    }

    @Test
    void newScenariosParse() {
        for (String id : new String[]{"S19", "S23", "S25", "S26"}) {
            Scenario s = ScenarioCatalog.load(NO_OVERRIDES, id, Scale.FULL);
            assertThat(s.id).isEqualTo(id);
        }
        Scenario s19 = ScenarioCatalog.load(NO_OVERRIDES, "S19", Scale.FULL);
        assertThat(s19.variants).anySatisfy(v -> assertThat(v.expectFail).containsExactly("C21"));
        assertThat(s19.audit).isTrue();
    }
}
