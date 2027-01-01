package space.aliwassouf.ledgerdemo.perf.report;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class ReportWriterTest {

    @Test
    void theReportIsNamedAfterTheScenarioAndTheRunDateAndTime() {
        Map<String, Object> results = Map.of("runId", "20261213-113952",
                "scenarios", List.of(Map.of("id", "S19")));

        assertThat(ReportWriter.fileName(results)).isEqualTo("S19-20261213-113952.html");
    }

    @Test
    void aRunOfSeveralScenariosNamesThemAll() {
        Map<String, Object> results = Map.of("runId", "20261213-113952",
                "scenarios", List.of(Map.of("id", "S7"), Map.of("id", "S19")));

        assertThat(ReportWriter.fileName(results)).isEqualTo("S7_S19-20261213-113952.html");
    }
}
