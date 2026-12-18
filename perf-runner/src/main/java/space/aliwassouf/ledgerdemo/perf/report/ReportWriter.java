package space.aliwassouf.ledgerdemo.perf.report;

import space.aliwassouf.ledgerdemo.perf.util.Json;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * Writes the single self-contained report, named {@code <scenarios>-<run date>-<run time>.html}
 * (for example {@code S19-20261213-113952.html}, the run id is in UTC) (section 8): no CDN or network access; JS, CSS
 * and the data ({@code <script type="application/json" id="data">}) are inline.
 */
public final class ReportWriter {

    private ReportWriter() {
    }

    /** The report's file name: the scenario ids joined by '_', then the run id, e.g. S7_S19-20261213-113952.html. */
    public static String fileName(Map<String, Object> results) {
        String runId = String.valueOf(results.getOrDefault("runId", "run"));
        List<?> scenarios = results.get("scenarios") instanceof List<?> l ? l : List.of();
        String names = scenarios.stream()
                .map(s -> s instanceof Map<?, ?> m ? String.valueOf(m.get("id")) : null)
                .filter(id -> id != null && !id.equals("null"))
                .collect(Collectors.joining("_"));
        return (names.isEmpty() ? "report" : names) + "-" + runId + ".html";
    }

    /** Writes the report into {@code dir} under {@link #fileName}. */
    public static Path writeInto(Path dir, Map<String, Object> results) throws IOException {
        return write(dir.resolve(fileName(results)), results);
    }

    public static Path write(Path file, Map<String, Object> results) throws IOException {
        String template;
        try (InputStream in = ReportWriter.class.getResourceAsStream("/report-template.html")) {
            template = new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
        String json = Json.write(results).replace("</", "<\\/").replace("\"NaN\"", "null")
                .replace("\"Infinity\"", "null").replace("\"-Infinity\"", "null");
        String html = template.replace("/*__DATA__*/{}", json);
        Files.writeString(file, html, StandardCharsets.UTF_8);
        return file;
    }

    /** Regenerates a report from an existing results.json: {@code java -cp perf-runner.jar ...ReportWriter dir}. */
    public static void main(String[] args) throws IOException {
        Path dir = Path.of(args[0]);
        System.out.println(writeInto(dir, Json.readMap(dir.resolve("results.json"))));
    }
}
