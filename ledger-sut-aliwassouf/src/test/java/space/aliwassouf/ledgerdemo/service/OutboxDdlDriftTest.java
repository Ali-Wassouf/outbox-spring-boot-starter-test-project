package space.aliwassouf.ledgerdemo.service;

import org.junit.jupiter.api.Test;
import org.springframework.core.io.Resource;
import org.springframework.core.io.support.PathMatchingResourcePatternResolver;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Finding T1: the outbox migrations here are copies of the DDL shipped inside the installed
 * outbox-core jar. Every statement in the library's PostgreSQL DDL must appear, normalized, in
 * this project's migrations, so the copies can't silently fall behind the library again.
 */
class OutboxDdlDriftTest {

    private final PathMatchingResourcePatternResolver resolver = new PathMatchingResourcePatternResolver();

    @Test
    void migrationsContainEveryStatementOfTheInstalledLibraryDdl() throws IOException {
        Resource[] libraryDdl = resolver.getResources("classpath*:space/aliwassouf/outbox/ddl/postgresql/*.sql");
        assertThat(libraryDdl).as("outbox-core DDL on the classpath").isNotEmpty();

        Set<String> ours = new TreeSet<>();
        for (Resource migration : resolver.getResources("classpath*:db/migration/ledger/*.sql")) {
            ours.addAll(statements(read(migration)));
        }

        List<String> missing = new ArrayList<>();
        for (Resource ddl : libraryDdl) {
            for (String statement : statements(read(ddl))) {
                if (!ours.contains(statement)) {
                    missing.add(ddl.getFilename() + ": " + statement);
                }
            }
        }
        assertThat(missing).as("library DDL statements missing from db/migration/ledger").isEmpty();
    }

    private static String read(Resource resource) throws IOException {
        try (var in = resource.getInputStream()) {
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    static List<String> statements(String sql) {
        StringBuilder withoutComments = new StringBuilder();
        for (String line : sql.split("\n")) {
            int comment = line.indexOf("--");
            withoutComments.append(comment >= 0 ? line.substring(0, comment) : line).append(' ');
        }
        List<String> result = new ArrayList<>();
        for (String statement : withoutComments.toString().split(";")) {
            String normalized = statement.replaceAll("\\s+", " ").replaceAll("\\s*([(),])\\s*", "$1")
                    .trim().toLowerCase();
            if (!normalized.isEmpty()) {
                result.add(normalized);
            }
        }
        return result;
    }
}
