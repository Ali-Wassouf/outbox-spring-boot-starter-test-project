package space.aliwassouf.ledgerdemo.perf.instrumentation;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.JdbcTemplate;
import space.aliwassouf.outbox.core.partition.PartitionAssignmentCalculator;
import space.aliwassouf.outbox.core.partition.RelayInstanceRegistrar;
import space.aliwassouf.outbox.core.relay.OutboxEventFetcher;
import space.aliwassouf.outbox.core.repository.OutboxEventRepository;

import javax.sql.DataSource;

/**
 * Traces the library without changing its code: decorates the {@link OutboxEventFetcher} and
 * {@link OutboxEventRepository} beans (dependents such as the relay and the reaper receive the
 * decorated bean) and watches the partition assignment.
 */
@AutoConfiguration(after = PerfTraceAutoConfiguration.class)
@ConditionalOnClass(OutboxEventFetcher.class)
@ConditionalOnProperty(prefix = "perf.trace", name = "enabled", havingValue = "true")
public class OutboxTracingAutoConfiguration {

    @Bean
    static BeanPostProcessor outboxTracingPostProcessor(ObjectProvider<DataSource> dataSource,
                                                        org.springframework.core.env.Environment env) {
        String node = env.getProperty("perf.node", PerfTraceAutoConfiguration.hostname());
        return new BeanPostProcessor() {
            @Override
            public Object postProcessAfterInitialization(Object bean, String beanName) {
                if (bean instanceof TracingOutboxEventFetcher || bean instanceof TracingMarker) {
                    return bean;
                }
                if (bean instanceof OutboxEventFetcher fetcher) {
                    return new TracingOutboxEventFetcher(fetcher, node);
                }
                if (bean instanceof OutboxEventRepository repository) {
                    return OutboxRepositoryTracer.wrap(repository,
                            () -> new JdbcTemplate(dataSource.getObject()), node);
                }
                return bean;
            }
        };
    }

    @Bean(destroyMethod = "close")
    PartitionWatcher perfPartitionWatcher(ObjectProvider<PartitionAssignmentCalculator> calculator,
                                          ObjectProvider<RelayInstanceRegistrar> registrar,
                                          org.springframework.core.env.Environment env) {
        return new PartitionWatcher(calculator.getIfAvailable(), registrar.getIfAvailable(),
                env.getProperty("perf.node", PerfTraceAutoConfiguration.hostname()));
    }

    /** Marks proxies this module created, so they are never wrapped twice. */
    public interface TracingMarker {
    }
}
