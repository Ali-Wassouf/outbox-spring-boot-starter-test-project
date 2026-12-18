package space.aliwassouf.ledgerdemo.service.account;

public enum TransactionType {
    DEPOSIT,
    WITHDRAW,
    TRANSFER_IN,
    TRANSFER_OUT,
    /** Balance-neutral event written by /perf/multi-publish (amount 0), used to test L5. */
    NOOP;

    /** Signed effect on the balance, used by the balance replay check (C11). */
    public long signed(long amountCents) {
        return switch (this) {
            case DEPOSIT, TRANSFER_IN -> amountCents;
            case WITHDRAW, TRANSFER_OUT -> -amountCents;
            case NOOP -> 0;
        };
    }
}
