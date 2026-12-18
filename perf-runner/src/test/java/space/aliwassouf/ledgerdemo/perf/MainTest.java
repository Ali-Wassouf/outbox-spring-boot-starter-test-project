package space.aliwassouf.ledgerdemo.perf;

import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class MainTest {

    private static Map<String, Object> rep(String c21Status) {
        Map<String, Object> c21 = new LinkedHashMap<>(Map.of("id", "C21", "status", c21Status, "violations", 3L));
        Map<String, Object> c12 = new LinkedHashMap<>(Map.of("id", "C12", "status", "PASS", "violations", 0L));
        Map<String, Object> inv = new LinkedHashMap<>();
        inv.put("C12", c12);
        inv.put("C21", c21);
        Map<String, Object> rep = new LinkedHashMap<>();
        rep.put("invariants", inv);
        return rep;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> inv(Map<String, Object> rep, String id) {
        return (Map<String, Object>) ((Map<String, Object>) rep.get("invariants")).get(id);
    }

    @Test
    void anExpectedFailureThatFailsIsADetectionAndDoesNotFailTheVariant() {
        Map<String, Object> rep = rep("FAIL");
        Main.expectedFailures(rep, List.of("C21"), List.of());
        assertThat(inv(rep, "C21").get("status")).isEqualTo("PASS");
        assertThat(inv(rep, "C21").get("statusAsChecked")).isEqualTo("FAIL");
        assertThat(inv(rep, "C21").get("expectedFail")).isEqualTo(true);
        assertThat(Main.summarize(List.of(rep)).get("invariantVerdict")).isEqualTo("PASS");
    }

    @Test
    void anExpectedFailureThatPassesMeansTheCheckMissedItAndFailsTheVariant() {
        Map<String, Object> rep = rep("PASS");
        Main.expectedFailures(rep, List.of("C21"), List.of());
        assertThat(inv(rep, "C21").get("status")).isEqualTo("FAIL");
        assertThat(inv(rep, "C12").get("status")).isEqualTo("PASS");
        assertThat(Main.summarize(List.of(rep)).get("invariantVerdict")).isEqualTo("FAIL");
    }

    @Test
    void aConsequentialFailureInAControlIsReportedAsInfo() {
        Map<String, Object> rep = rep("FAIL");
        inv(rep, "C12").put("status", "FAIL");
        Main.expectedFailures(rep, List.of("C21"), List.of("C12"));
        assertThat(inv(rep, "C12").get("status")).isEqualTo("INFO");
        assertThat(Main.summarize(List.of(rep)).get("invariantVerdict")).isEqualTo("PASS");
    }
}
