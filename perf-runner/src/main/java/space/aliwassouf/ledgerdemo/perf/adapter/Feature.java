package space.aliwassouf.ledgerdemo.perf.adapter;

import java.util.List;

/**
 * What an outbox library claims to do, as its adapter declares it. An invariant or scenario that
 * needs a feature the library lacks is a SKIP with the reason, never a FAIL: libraries are graded
 * only on what they claim.
 */
public enum Feature {
    ATTEMPTS("counts delivery attempts per row", List.of("C6", "C7")),
    RETRY_BACKOFF("schedules retries with a backoff", List.of("C15")),
    CLAIM_OWNERSHIP("a row is claimed by one instance at a time, with an owner", List.of("C12", "C21")),
    PARTITIONS("instances split the outbox between them and heartbeat", List.of("C8", "C10")),
    GRACEFUL_RELEASE("a stopped instance hands its claims back", List.of("C19")),
    PER_AGGREGATE_ORDER("delivers each aggregate in order", List.of("C3", "C5")),
    HEAD_MARKER("keeps each aggregate's head marked", List.of("C22")),
    CLEANUP("deletes or archives old rows", List.of("C10")),
    /** The system under test writes the perf-instrumentation relay trace (claims, handler runs, reaping). */
    RELAY_TRACE("emits the perf-instrumentation relay trace", List.of("C6")),
    /** Delivered rows stay in the outbox table until cleanup, so a delivered event with no row is lost. */
    RETAINS_ROWS("keeps delivered rows until cleanup", List.of("C1")),
    /** The system under test offers POST /perf/requeue-failed (S26). */
    REQUEUE("puts FAILED events back on request", List.of()),
    /** The adapter can write a backlog straight into the library's tables (S13, S23). */
    PRELOAD("the adapter can preload a backlog into the library's tables", List.of()),
    /** The library build under test is installed and verified by scripts/install-library.sh (B1 to B4, S16). */
    PROVENANCE("the library build is installed and verified before every run", List.of());

    private final String meaning;
    private final List<String> invariants;

    Feature(String meaning, List<String> invariants) {
        this.meaning = meaning;
        this.invariants = invariants;
    }

    public String meaning() {
        return meaning;
    }

    /** The invariants that need this feature (all of them, for C10: PARTITIONS or CLEANUP is enough). */
    public List<String> invariants() {
        return invariants;
    }
}
