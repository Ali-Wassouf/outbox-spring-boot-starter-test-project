package space.aliwassouf.ledgerdemo.service.outbox;

/**
 * Sends one record and returns only once the destination acknowledged it. The handler delegates
 * here so perf mode can wrap the real Kafka transport with {@code ChaosTransport} (finding T14).
 */
public interface Transport {

    void send(OutboundMessage message) throws Exception;
}
