package space.aliwassouf.ledgerdemo.service.outbox;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.ApplicationListener;
import org.springframework.context.event.ContextClosedEvent;
import org.springframework.stereotype.Component;
import space.aliwassouf.ledgerdemo.perf.instrumentation.Trace;
import space.aliwassouf.ledgerdemo.service.account.AccountService;
import space.aliwassouf.ledgerdemo.service.account.AccountTransactionRecordedPayload;
import space.aliwassouf.outbox.core.handler.EventHandler;
import space.aliwassouf.outbox.core.handler.OutboxEventMetadata;
import tools.jackson.databind.ObjectMapper;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Sends each event to {@code account-events}, keyed by account id. Headers:
 * <ul>
 *   <li>{@code outbox_event_id}: the outbox row id</li>
 *   <li>{@code aggregate_version}: the gapless per-account version the consumer orders by (T3)</li>
 *   <li>{@code business_tx_id}: the account_transaction id (T4)</li>
 *   <li>{@code sequence_number}: informational only, not contiguous per account</li>
 * </ul>
 * Records the handler outcome in the perf trace: failures always, successes for sampled accounts.
 */
@Component
public class KafkaAccountEventHandler implements EventHandler<AccountTransactionRecordedPayload>,
        ApplicationListener<ContextClosedEvent> {

    public static final String TOPIC = "account-events";
    public static final String OUTBOX_EVENT_ID_HEADER = "outbox_event_id";
    public static final String SEQUENCE_NUMBER_HEADER = "sequence_number";
    public static final String AGGREGATE_VERSION_HEADER = "aggregate_version";

    private final Transport transport;
    private final ObjectMapper objectMapper;
    private final Duration handlerTimeout;

    /** Set when the application starts closing, before the relay stops and interrupts its handlers. */
    private volatile boolean closing;

    public KafkaAccountEventHandler(Transport transport, ObjectMapper objectMapper,
            @Value("${outbox.relay.handler-timeout:1m}") Duration handlerTimeout) {
        this.transport = transport;
        this.objectMapper = objectMapper;
        this.handlerTimeout = handlerTimeout;
    }

    @Override
    public void onApplicationEvent(ContextClosedEvent event) {
        closing = true;
    }

    /**
     * The relay interrupts a handler for two reasons: its handler timeout (an attempt that counts) or
     * shutdown (must not count, L1). Until 13 Dec this was guessed from how long the handler had run
     * (95% of the timeout), but the relay's timer starts when it hands the event over, not when this
     * thread starts: on a replica just restarted and short of CPU and connections (S7), the handler
     * started late, ran under 95%, and a real timeout was traced as a shutdown. C6 then reported the
     * correctly counted attempt as wasted. Whether the application is closing is the real answer.
     */
    static String interruptPhase(boolean closing) {
        return closing ? "HANDLER_INTERRUPTED" : "HANDLER_TIMEOUT";
    }

    @Override
    public String eventType() {
        return AccountService.EVENT_TYPE_TRANSACTION_RECORDED;
    }

    @Override
    public Class<AccountTransactionRecordedPayload> payloadType() {
        return AccountTransactionRecordedPayload.class;
    }

    @Override
    public void handle(AccountTransactionRecordedPayload payload, OutboxEventMetadata metadata) throws Exception {
        String json = objectMapper.writeValueAsString(payload);
        String btx = payload.transactionId() == null ? metadata.headers().get(AccountService.BUSINESS_TX_ID_HEADER)
                : payload.transactionId().toString();
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put(OUTBOX_EVENT_ID_HEADER, metadata.id().toString());
        headers.put(AGGREGATE_VERSION_HEADER, String.valueOf(metadata.aggregateVersion()));
        headers.put(AccountService.BUSINESS_TX_ID_HEADER, btx);
        headers.put(SEQUENCE_NUMBER_HEADER, String.valueOf(metadata.sequenceNumber()));
        OutboundMessage message = new OutboundMessage(TOPIC, payload.accountId().toString(), json, headers,
                metadata.id(), metadata.aggregateId(), metadata.aggregateVersion(), btx, metadata.attempts() + 1);

        boolean sampled = Trace.sampled(metadata.aggregateId());
        long start = System.nanoTime();
        if (sampled) {
            trace("HANDLER_START", message).emit();
        }
        try {
            transport.send(message);
        } catch (InterruptedException e) {
            long elapsedMs = (System.nanoTime() - start) / 1_000_000;
            trace(interruptPhase(closing), message).put("ms", elapsedMs)
                    .put("timeoutMs", handlerTimeout.toMillis()).emit();
            Thread.currentThread().interrupt();
            throw e;
        } catch (Exception e) {
            trace("HANDLER_FAILED", message).put("cause", e.getClass().getSimpleName())
                    .put("ms", (System.nanoTime() - start) / 1_000_000).emit();
            throw e;
        }
        if (sampled) {
            trace("DELIVERED", message).put("us", (System.nanoTime() - start) / 1_000).emit();
        }
    }

    private static Trace.Entry trace(String phase, OutboundMessage m) {
        return Trace.entry(phase).id(m.eventId()).agg(m.aggregateId()).version(m.aggregateVersion())
                .btx(m.businessTxId()).attempt(m.attempt());
    }
}
