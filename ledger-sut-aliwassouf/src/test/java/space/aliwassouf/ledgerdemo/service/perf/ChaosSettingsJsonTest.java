package space.aliwassouf.ledgerdemo.service.perf;

import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * perf-runner posts only the fields a scenario sets (S19: the two latency fields) and {@code {}} to
 * turn chaos off. Jackson 3 rejects a missing primitive by default, so until 13 Dec every such POST
 * failed with 400 and the Compose runs of S5-S7, S9, S10, S14, S19 and S25 ran without chaos.
 */
class ChaosSettingsJsonTest {

    private final JsonMapper json = JsonMapper.builder().build();

    @Test
    void aPartialBodySetsItsFieldsAndLeavesTheRestOff() {
        ChaosSettings s = json.readValue("{\"latencyMedianMs\":4000,\"latencyP99Ms\":8000}", ChaosSettings.class);

        assertThat(s.latencyMedianMs()).isEqualTo(4000);
        assertThat(s.latencyP99Ms()).isEqualTo(8000);
        assertThat(s.slowdownFactor()).isEqualTo(1);
        assertThat(s.poisonRate()).isZero();
        assertThat(s.hangMs()).isZero();
        assertThat(s.poisonTxIds()).isEmpty();
    }

    @Test
    void anEmptyBodyTurnsChaosOff() {
        assertThat(json.readValue("{}", ChaosSettings.class)).isEqualTo(ChaosSettings.off());
    }
}
