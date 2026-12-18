package space.aliwassouf.ledgerdemo.embedded;

/** The event published per request; {@code txId} is the business transaction id. */
public record Payload(String txId, String accountId, long amountCents) {
}
