package space.aliwassouf.ledgerdemo.perf.load;

/**
 * One request. Times are host epoch microseconds; latency is measured from {@code intendedUs}, the
 * time the open-model schedule said to send it, so a stalled system can't hide its slowness
 * (coordinated omission).
 *
 * @param status HTTP status, or -1 for a timeout/transport error ("outcome unknown")
 */
public record RequestRecord(
        String op,
        long intendedUs,
        long startUs,
        long endUs,
        int status,
        String[] txIds,
        boolean lockFailure,
        String target,
        String error) {

    public boolean ok() {
        return status / 100 == 2;
    }
}
