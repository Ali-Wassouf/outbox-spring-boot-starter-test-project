package space.aliwassouf.ledgerdemo.perf.trace;

import space.aliwassouf.ledgerdemo.perf.util.Json;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import java.util.zip.GZIPOutputStream;

/**
 * Merges the per-container {@code trace-*.ndjson} files onto one timeline. Each node's CLOCK lines
 * give its offset to Postgres time ({@code pg - (before + after) / 2}, median over the run); the
 * runner's own offset maps Postgres time onto host time, which is the clock the load generator's
 * intended times use. Every merged entry's {@code t} is host epoch microseconds.
 */
public final class TraceCollector {

    public record Merged(List<Map<String, Object>> entries, Map<String, Object> clocks, long drops, long parseErrors) {
    }

    private TraceCollector() {
    }

    public static Merged collect(Path dir, long hostOffsetUs, Path mergedOut) throws IOException {
        List<Map<String, Object>> all = new ArrayList<>();
        long parseErrors = 0;
        List<Path> files;
        try (Stream<Path> list = Files.list(dir)) {
            files = list.filter(p -> p.getFileName().toString().startsWith("trace-")
                    && p.getFileName().toString().endsWith(".ndjson")).sorted().toList();
        }
        for (Path file : files) {
            try (BufferedReader reader = Files.newBufferedReader(file, StandardCharsets.UTF_8)) {
                String line;
                while ((line = reader.readLine()) != null) {
                    if (line.isBlank()) {
                        continue;
                    }
                    try {
                        all.add(Json.parseMap(line));
                    } catch (RuntimeException e) {
                        parseErrors++; // a line cut short by docker kill
                    }
                }
            }
        }

        Map<String, List<Long>> offsets = new HashMap<>();
        Map<String, Long> errors = new HashMap<>();
        Map<String, Long> drops = new HashMap<>();
        for (Map<String, Object> e : all) {
            String node = String.valueOf(e.get("node"));
            if ("CLOCK".equals(e.get("ph"))) {
                long before = ((Number) e.get("before")).longValue();
                long after = ((Number) e.get("after")).longValue();
                long pg = ((Number) e.get("pg")).longValue();
                offsets.computeIfAbsent(node, k -> new ArrayList<>()).add(pg - (before + after) / 2);
                errors.merge(node, (after - before) / 2, Math::max);
            } else if ("DROPS".equals(e.get("ph"))) {
                drops.merge(node, ((Number) e.get("dropped")).longValue(), Math::max);
            }
        }
        Map<String, Long> nodeOffset = new HashMap<>();
        offsets.forEach((node, list) -> {
            Collections.sort(list);
            nodeOffset.put(node, list.get(list.size() / 2));
        });
        long fallback = nodeOffset.values().stream().sorted().skip(nodeOffset.size() / 2).findFirst().orElse(hostOffsetUs);
        for (Map<String, Object> e : all) {
            long off = nodeOffset.getOrDefault(String.valueOf(e.get("node")), fallback);
            e.put("t", ((Number) e.get("t")).longValue() + off - hostOffsetUs);
        }
        all.sort(Comparator.comparingLong(e -> ((Number) e.get("t")).longValue()));

        if (mergedOut != null) {
            try (Writer w = new OutputStreamWriter(new GZIPOutputStream(Files.newOutputStream(mergedOut)),
                    StandardCharsets.UTF_8)) {
                for (Map<String, Object> e : all) {
                    w.write(Json.write(e));
                    w.write('\n');
                }
            }
        }

        Map<String, Object> clocks = new LinkedHashMap<>();
        Map<String, Object> perNode = new LinkedHashMap<>();
        long maxError = 0;
        long maxSpread = 0;
        for (Map.Entry<String, List<Long>> e : offsets.entrySet()) {
            List<Long> list = e.getValue();
            long spread = list.get(list.size() - 1) - list.get(0);
            maxSpread = Math.max(maxSpread, spread);
            maxError = Math.max(maxError, errors.getOrDefault(e.getKey(), 0L));
            perNode.put(e.getKey(), Map.of("offsetUs", nodeOffset.get(e.getKey()) - hostOffsetUs,
                    "errorUs", errors.getOrDefault(e.getKey(), 0L), "driftUs", spread, "samples", list.size()));
        }
        clocks.put("nodes", perNode);
        clocks.put("hostToPgOffsetUs", hostOffsetUs);
        clocks.put("maxOffsetErrorUs", maxError);
        clocks.put("maxDriftUs", maxSpread);
        long totalDrops = drops.values().stream().mapToLong(Long::longValue).sum();
        return new Merged(all, clocks, totalDrops, parseErrors);
    }
}
