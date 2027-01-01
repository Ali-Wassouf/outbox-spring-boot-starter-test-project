package space.aliwassouf.ledgerdemo.perf.provenance;

import space.aliwassouf.ledgerdemo.perf.util.Json;
import space.aliwassouf.ledgerdemo.perf.util.Sh;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;
import java.util.stream.Stream;

/**
 * Phase 0 provenance checks (findings B1 to B4), run before every run:
 * <ol>
 *   <li>perf-out/build-info.json exists and its version matches outbox.version</li>
 *   <li>the jars in ~/.m2 match the hashes recorded at install time</li>
 *   <li>no library source file is newer than the install (else STALE BUILD, or refuse)</li>
 *   <li>the outbox jars inside the built system-under-test jar match step 2</li>
 *   <li>after the image build: the jar inside the image is the one built on the host</li>
 * </ol>
 * Checks 1 to 4 are about outbox-spring-boot-starter's install record (adapter feature PROVENANCE);
 * for other libraries only check 5 runs, and the report says the build was not verified.
 */
public final class BuildInfoVerifier {

    public record Check(String id, String name, boolean ok, String detail) {
    }

    private final Path root;
    private final String outboxVersion;
    /** The system-under-test module whose target/app.jar is checked. */
    private final String serviceModule;
    /** Null: checks 1 to 4 apply; else why they don't (another library). */
    private final String notApplicable;
    private final List<Check> checks = new ArrayList<>();
    private Map<String, Object> buildInfo = Map.of();
    private boolean stale;
    private boolean imageUnverified;

    public BuildInfoVerifier(Path root, String outboxVersion) {
        this(root, outboxVersion, "ledger-sut-aliwassouf", null);
    }

    public BuildInfoVerifier(Path root, String outboxVersion, String serviceModule, String notApplicable) {
        this.root = root;
        this.outboxVersion = outboxVersion;
        this.serviceModule = serviceModule;
        this.notApplicable = notApplicable;
    }

    private Path serviceJar() {
        return root.resolve(serviceModule + "/target/app.jar");
    }

    public void verifyHostBuild() {
        if (notApplicable != null) {
            checks.add(new Check("1", "library build recorded by install-library.sh", true, "not checked: " + notApplicable));
            return;
        }
        Path file = root.resolve("perf-out/build-info.json");
        if (!Files.exists(file)) {
            checks.add(new Check("1", "build-info.json present, version matches", false,
                    "missing: run scripts/install-library.sh"));
            return;
        }
        buildInfo = Json.readMap(file);
        String version = String.valueOf(buildInfo.get("version"));
        checks.add(new Check("1", "build-info.json version matches outbox.version", version.equals(outboxVersion),
                "build-info " + version + ", outbox.version " + outboxVersion));

        Path m2 = Path.of(System.getProperty("maven.repo.local",
                System.getProperty("user.home") + "/.m2/repository"), "space/aliwassouf");
        @SuppressWarnings("unchecked")
        Map<String, Object> jars = (Map<String, Object>) buildInfo.getOrDefault("jars", Map.of());
        List<String> mismatched = new ArrayList<>();
        for (Map.Entry<String, Object> jar : jars.entrySet()) {
            Path path = m2.resolve(jar.getKey() + "/" + version + "/" + jar.getKey() + "-" + version + ".jar");
            String actual = sha256(path);
            if (!String.valueOf(jar.getValue()).equals(actual)) {
                mismatched.add(jar.getKey() + " (" + (actual == null ? "missing" : "changed") + ")");
            }
        }
        checks.add(new Check("2", "installed jars in ~/.m2 match build-info.json hashes",
                mismatched.isEmpty() && !jars.isEmpty(), mismatched.isEmpty() ? jars.size() + " jars match"
                        : "mismatch: " + String.join(", ", mismatched)));

        Instant builtAt = Instant.parse(String.valueOf(buildInfo.get("builtAt")));
        Path libraryDir = Path.of(String.valueOf(buildInfo.get("libraryDir")));
        List<String> newer = newerSources(libraryDir, builtAt);
        stale = !newer.isEmpty();
        checks.add(new Check("3", "no library source newer than the install", !stale,
                stale ? newer.size() + " newer file(s), e.g. " + newer.get(0)
                        + " - run scripts/install-library.sh" : "sources unchanged since " + builtAt));

        Path serviceJar = serviceJar();
        List<String> inner = new ArrayList<>();
        boolean innerOk = Files.exists(serviceJar);
        if (innerOk) {
            try (JarFile jar = new JarFile(serviceJar.toFile())) {
                for (Map.Entry<String, Object> expected : jars.entrySet()) {
                    if (expected.getKey().equals("outbox-test-support")) {
                        continue;
                    }
                    JarEntry entry = jar.getJarEntry("BOOT-INF/lib/" + expected.getKey() + "-" + version + ".jar");
                    String actual = entry == null ? null : sha256(jar.getInputStream(entry));
                    if (!String.valueOf(expected.getValue()).equals(actual)) {
                        innerOk = false;
                        inner.add(expected.getKey() + (actual == null ? " missing" : " differs"));
                    }
                }
            } catch (IOException e) {
                innerOk = false;
                inner.add(e.toString());
            }
        } else {
            inner.add(serviceModule + "/target/app.jar missing");
        }
        checks.add(new Check("4", "outbox jars inside " + serviceModule + "/target/app.jar match", innerOk,
                innerOk ? "BOOT-INF/lib matches the installed build" : String.join(", ", inner)));
    }

    /** Check 5: the image runs the jar built on the host. */
    public void verifyImage(String image) {
        String hostSha = sha256(serviceJar());
        Sh.Result result = Sh.run(root.toFile(), null, 120,
                List.of("docker", "run", "--rm", "--entrypoint", "sha256sum", image, "/app/app.jar"));
        String imageSha = result.ok() ? result.out().trim().split("\\s+")[0] : null;
        boolean ok = hostSha != null && hostSha.equals(imageSha);
        imageUnverified = !ok;
        checks.add(new Check("5", "image " + image + " runs the host-built jar", ok,
                ok ? "sha256 " + hostSha.substring(0, 12) : "host " + hostSha + ", image " + imageSha + " " + result.err()));
    }

    public boolean hostChecksPassed() {
        return checks.stream().filter(c -> !c.id().equals("5")).allMatch(Check::ok);
    }

    public boolean onlyStale() {
        return checks.stream().filter(c -> !c.ok()).allMatch(c -> c.id().equals("3"));
    }

    public boolean stale() {
        return stale;
    }

    public List<Check> checks() {
        return checks;
    }

    public Map<String, Object> report(boolean allowStale) {
        Map<String, Object> m = new LinkedHashMap<>(buildInfo);
        m.put("expectedVersion", outboxVersion);
        if (notApplicable != null) {
            m.put("notVerified", notApplicable);
        }
        m.put("stale", stale);
        m.put("allowStale", allowStale);
        m.put("imageUnverified", imageUnverified);
        List<Map<String, Object>> list = new ArrayList<>();
        for (Check c : checks) {
            list.add(Map.of("id", c.id(), "name", c.name(), "ok", c.ok(), "detail", c.detail()));
        }
        m.put("checks", list);
        return m;
    }

    private static List<String> newerSources(Path libraryDir, Instant builtAt) {
        List<String> newer = new ArrayList<>();
        if (!Files.isDirectory(libraryDir)) {
            newer.add(libraryDir + " (library dir not found)");
            return newer;
        }
        try (Stream<Path> files = Files.walk(libraryDir)) {
            files.filter(Files::isRegularFile)
                    .filter(p -> {
                        String s = p.toString();
                        return (s.contains("/src/") || s.endsWith("pom.xml")) && !s.contains("/target/");
                    })
                    .forEach(p -> {
                        try {
                            if (Files.getLastModifiedTime(p).toInstant().isAfter(builtAt.plusSeconds(1))) {
                                newer.add(libraryDir.relativize(p).toString());
                            }
                        } catch (IOException ignored) {
                            // unreadable file: ignore
                        }
                    });
        } catch (IOException e) {
            newer.add(e.toString());
        }
        return newer;
    }

    public static String sha256(Path path) {
        if (path == null || !Files.exists(path)) {
            return null;
        }
        try (InputStream in = Files.newInputStream(path)) {
            return sha256(in);
        } catch (IOException e) {
            return null;
        }
    }

    static String sha256(InputStream in) throws IOException {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] buffer = new byte[64 * 1024];
            int n;
            while ((n = in.read(buffer)) > 0) {
                digest.update(buffer, 0, n);
            }
            return HexFormat.of().formatHex(digest.digest());
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
