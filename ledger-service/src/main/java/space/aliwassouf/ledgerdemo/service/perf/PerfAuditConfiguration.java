package space.aliwassouf.ledgerdemo.service.perf;

import org.flywaydb.core.api.Location;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.flyway.autoconfigure.FlywayConfigurationCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * H1 (performance suite only): with {@code perf.audit=true} (env PERF_AUDIT) Flyway also applies
 * {@code classpath:db/migration/perf}, the outbox_event audit table and trigger. Without it the
 * schema is exactly the application's.
 */
@Configuration
@ConditionalOnProperty(prefix = "perf", name = "audit", havingValue = "true")
public class PerfAuditConfiguration {

    static final String LOCATION = "classpath:db/migration/perf";

    @Bean
    public FlywayConfigurationCustomizer perfAuditMigrations() {
        return configuration -> {
            List<Location> locations = new ArrayList<>(Arrays.asList(configuration.getLocations()));
            locations.add(new Location(LOCATION));
            configuration.locations(locations.toArray(Location[]::new));
        };
    }
}
