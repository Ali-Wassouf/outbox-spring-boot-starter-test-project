package space.aliwassouf.ledgerdemo.perf.instrumentation;

import java.nio.charset.StandardCharsets;
import java.util.zip.CRC32;

/**
 * Picks the accounts whose whole history is traced: CRC32 of the account id, modulo 10,000,
 * below {@code percent * 100}. perf-runner uses the identical function to know which accounts
 * the trace covers.
 */
public final class Sampling {

    private final int threshold;

    public Sampling(double percent) {
        this.threshold = (int) Math.round(Math.max(0, Math.min(100, percent)) * 100);
    }

    public boolean sampled(String accountId) {
        return bucket(accountId) < threshold;
    }

    public static int bucket(String accountId) {
        CRC32 crc = new CRC32();
        crc.update(accountId.getBytes(StandardCharsets.UTF_8));
        return (int) (crc.getValue() % 10_000);
    }
}
