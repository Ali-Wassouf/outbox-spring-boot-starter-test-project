package space.aliwassouf.ledgerdemo.service.outbox;

import org.springframework.stereotype.Component;
import space.aliwassouf.ledgerdemo.service.account.AccountService;
import space.aliwassouf.ledgerdemo.service.account.AccountTransactionRecordedPayload;
import space.aliwassouf.ledgerdemo.service.account.OutboxPort;
import space.aliwassouf.outbox.core.publisher.OutboxEventPublisher;

import java.util.Map;

/**
 * outbox-spring-boot-starter's side of the port: one outbox row per event, aggregate = account, and
 * business_tx_id also in the row's headers (DbSnapshot and the aged-row check read it there).
 */
@Component
public class StarterOutboxPort implements OutboxPort {

    private final OutboxEventPublisher publisher;

    public StarterOutboxPort(OutboxEventPublisher publisher) {
        this.publisher = publisher;
    }

    @Override
    public void publish(AccountTransactionRecordedPayload event) {
        publisher.publish(AGGREGATE_TYPE, event.accountId().toString(), EVENT_TYPE, event,
                Map.of(AccountService.BUSINESS_TX_ID_HEADER, event.transactionId().toString()));
    }
}
