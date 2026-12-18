package space.aliwassouf.ledgerdemo.perf.cluster;

import space.aliwassouf.ledgerdemo.perf.util.Http;

import java.time.Duration;
import java.util.Map;

/** Toxiproxy's HTTP API on localhost:8474 (proxies "postgres" and "kafka", see toxiproxy/toxiproxy.json). */
public final class Toxiproxy {

    private static final String API = "http://localhost:8474";
    private static final Duration TIMEOUT = Duration.ofSeconds(5);

    private Toxiproxy() {
    }

    public static void addLatency(String proxy, String name, double latencyMs) {
        Http.send("POST", API + "/proxies/" + proxy + "/toxics", Map.of("name", name, "type", "latency",
                "stream", "downstream", "toxicity", 1.0, "attributes", Map.of("latency", (int) latencyMs, "jitter", 0)),
                TIMEOUT);
    }

    public static void removeToxic(String proxy, String name) {
        Http.send("DELETE", API + "/proxies/" + proxy + "/toxics/" + name, null, TIMEOUT);
    }

    public static void setEnabled(String proxy, boolean enabled) {
        Http.send("POST", API + "/proxies/" + proxy, Map.of("enabled", enabled), TIMEOUT);
    }

    public static void reset() {
        Http.send("POST", API + "/reset", null, TIMEOUT);
    }
}
