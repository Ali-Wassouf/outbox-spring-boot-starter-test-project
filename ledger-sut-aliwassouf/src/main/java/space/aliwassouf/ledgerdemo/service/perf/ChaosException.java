package space.aliwassouf.ledgerdemo.service.perf;

/** A failure injected by {@link ChaosTransport}; the kind is in the message. */
public class ChaosException extends RuntimeException {

    public ChaosException(String kind) {
        super("chaos: " + kind, null, false, false);
    }
}
