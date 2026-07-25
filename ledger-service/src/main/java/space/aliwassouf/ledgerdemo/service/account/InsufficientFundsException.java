package space.aliwassouf.ledgerdemo.service.account;

import java.util.UUID;

public class InsufficientFundsException extends RuntimeException {

    public InsufficientFundsException(UUID accountId, long requestedAmountCents, long availableBalanceCents) {
        super("Account " + accountId + " has insufficient funds: requested " + requestedAmountCents
                + " cents, available " + availableBalanceCents + " cents");
    }
}