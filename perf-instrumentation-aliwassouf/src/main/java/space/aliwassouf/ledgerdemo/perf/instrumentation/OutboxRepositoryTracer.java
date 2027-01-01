package space.aliwassouf.ledgerdemo.perf.instrumentation;

import org.aopalliance.intercept.MethodInterceptor;
import org.aopalliance.intercept.MethodInvocation;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import space.aliwassouf.outbox.core.repository.OutboxEventRepository;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Supplier;

/**
 * Decorates the outbox repository: the result of each guarded completion write becomes a trace
 * line (0 rows updated = MARK_SKIPPED), and every row the reaper releases is recorded by id
 * (REAPED). Faults (retry, failed, skipped, reaped) are always recorded; successes only for
 * sampled accounts.
 *
 * <p>To know which rows the reaper releases, the decorator first locks the expired PROCESSING
 * rows ({@code FOR UPDATE}, inside the reaper's own transaction) and reads their ids, so the
 * library's UPDATE that follows touches exactly those rows.
 */
final class OutboxRepositoryTracer implements MethodInterceptor {

    private final Supplier<JdbcTemplate> jdbc;
    private final String node;

    private OutboxRepositoryTracer(Supplier<JdbcTemplate> jdbc, String node) {
        this.jdbc = jdbc;
        this.node = node;
    }

    static OutboxEventRepository wrap(OutboxEventRepository target, Supplier<JdbcTemplate> jdbc, String node) {
        ProxyFactory factory = new ProxyFactory();
        factory.setTarget(target);
        factory.addInterface(OutboxEventRepository.class);
        factory.addInterface(OutboxTracingAutoConfiguration.TracingMarker.class);
        factory.addAdvice(new OutboxRepositoryTracer(jdbc, node));
        return (OutboxEventRepository) factory.getProxy(OutboxEventRepository.class.getClassLoader());
    }

    @Override
    public Object invoke(MethodInvocation invocation) throws Throwable {
        String name = invocation.getMethod().getName();
        Object[] args = invocation.getArguments();
        if (name.equals("releaseExpiredClaims") && args.length == 3) {
            return reap(invocation, (Instant) args[0]);
        }
        Object result = invocation.proceed();
        switch (name) {
            case "renewClaimIfOwned" -> onCompletion((UUID) args[0], (Integer) result, "HANDLER_TURN", "renew", null);
            case "markPublishedIfOwned" -> onCompletion((UUID) args[0], (Integer) result, "MARK_PUBLISHED", "publish", null);
            case "markPendingRetryIfOwned" -> onCompletion((UUID) args[0], (Integer) result, "MARK_RETRY", "retry", (Integer) args[3]);
            case "markFailedIfOwned" -> onCompletion((UUID) args[0], (Integer) result, "MARK_FAILED", "failed", (Integer) args[3]);
            default -> {
            }
        }
        return result;
    }

    private void onCompletion(UUID id, Integer updated, String phase, String stage, Integer newAttempts) {
        ClaimRegistry.Meta meta = ClaimRegistry.get(id);
        boolean ok = updated != null && updated > 0;
        boolean always = !ok || phase.equals("MARK_RETRY") || phase.equals("MARK_FAILED");
        boolean sampled = meta != null && meta.sampled();
        if (always || sampled) {
            Trace.Entry entry = Trace.entry(ok ? phase : "MARK_SKIPPED").node(node).id(id).put("stage", stage);
            if (meta != null) {
                entry.agg(meta.aggregateId()).version(meta.version()).btx(meta.btx()).batch(meta.batch());
            }
            if (newAttempts != null) {
                entry.attempt(newAttempts);
            }
            entry.emit();
        }
        if (ok && (phase.equals("MARK_PUBLISHED") || phase.equals("MARK_FAILED"))) {
            ClaimRegistry.CLAIMED.remove(id);
        }
    }

    private Object reap(MethodInvocation invocation, Instant cutoff) throws Throwable {
        JdbcTemplate template = jdbc.get();
        List<Map<String, Object>> rows = template.queryForList(
                "select id, aggregate_id, aggregate_version, attempts, locked_by, headers from outbox_event "
                        + "where status = 'PROCESSING' and processing_started_at < ? for update",
                Timestamp.from(cutoff));
        Object result = invocation.proceed();
        if (!rows.isEmpty()) {
            for (Map<String, Object> row : rows) {
                UUID id = (UUID) row.get("id");
                String status = template.queryForObject("select status from outbox_event where id = ?",
                        String.class, id);
                Trace.entry("REAPED").node(node).id(id).agg((String) row.get("aggregate_id"))
                        .version(((Number) row.get("aggregate_version")).longValue())
                        .attempt(((Number) row.get("attempts")).intValue() + 1)
                        .btx(ClaimRegistry.btxFromHeaders((String) row.get("headers")))
                        .put("from", row.get("locked_by")).put("to", status).emit();
            }
        }
        return result;
    }
}
