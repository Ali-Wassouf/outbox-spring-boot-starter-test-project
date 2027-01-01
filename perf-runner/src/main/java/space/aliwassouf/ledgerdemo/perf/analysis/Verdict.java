package space.aliwassouf.ledgerdemo.perf.analysis;

/** PASS, WARN, FAIL, INFO (report-only) and SKIP (not checked in this scenario). */
public enum Verdict {
    PASS, WARN, FAIL, INFO, SKIP;

    public static Verdict worst(Verdict a, Verdict b) {
        return a.rank() >= b.rank() ? a : b;
    }

    int rank() {
        return switch (this) {
            case FAIL -> 4;
            case WARN -> 3;
            case INFO -> 1;
            case SKIP -> 0;
            case PASS -> 2;
        };
    }
}
