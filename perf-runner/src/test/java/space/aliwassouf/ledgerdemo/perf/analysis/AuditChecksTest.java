package space.aliwassouf.ledgerdemo.perf.analysis;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Follow-up plan section 6: every audit-based invariant is shown to FAIL on synthetic data that
 * violates it, and to PASS on the matching legal history, before a PASS on a real run means anything.
 */
class AuditChecksTest {

    private static final UUID E1 = UUID.fromString("00000000-0000-0000-0000-000000000001");
    private static final UUID E2 = UUID.fromString("00000000-0000-0000-0000-000000000002");

    /** Builds an audit trail; times in seconds of database time. */
    private static final class Trail {
        final List<DbSnapshot.Audit> rows = new ArrayList<>();
        long nextId = 1;
        long nextTx = 100;

        Trail insert(UUID id, double t) {
            return add(id, 'I', null, "PENDING", 0, null, 0, 0, t, nextTx++);
        }

        Trail claim(UUID id, String owner, int attempts, double t) {
            return add(id, 'U', "PENDING", "PROCESSING", attempts, owner, us(t), 0, t, nextTx++);
        }

        Trail renew(UUID id, String owner, int attempts, double t) {
            return add(id, 'U', "PROCESSING", "PROCESSING", attempts, owner, us(t), 0, t, nextTx++);
        }

        Trail published(UUID id, int attempts, double t) {
            return add(id, 'U', "PROCESSING", "PUBLISHED", attempts, null, 0, 0, t, nextTx++);
        }

        Trail retry(UUID id, int attempts, double t, double nextRetryAt) {
            return add(id, 'U', "PROCESSING", "PENDING", attempts, null, 0, us(nextRetryAt), t, nextTx++);
        }

        Trail reaped(UUID id, int attempts, double t, long tx) {
            return add(id, 'U', "PROCESSING", "PENDING", attempts, null, 0, 0, t, tx);
        }

        Trail deadLettered(UUID id, int attempts, double t, long tx) {
            return add(id, 'U', "PROCESSING", "FAILED", attempts, null, 0, 0, t, tx);
        }

        Trail released(UUID id, int attempts, double t) {
            return add(id, 'U', "PROCESSING", "PENDING", attempts, null, 0, 0, t, nextTx++);
        }

        Trail requeue(UUID id, double t) {
            return add(id, 'U', "FAILED", "PENDING", 0, null, 0, 0, t, nextTx++);
        }

        Trail add(UUID id, char op, String from, String to, int attempts, String owner, long psa, long nra, double t,
                long tx) {
            rows.add(new DbSnapshot.Audit(nextId++, id, op, from, to, attempts, owner, psa, nra, "agg-" + id, 1, us(t), tx));
            return this;
        }

        AuditChecks check(AuditChecks.Params p) {
            return new AuditChecks(rows, p);
        }

        AuditChecks check() {
            return check(params());
        }
    }

    private static long us(double sec) {
        return (long) (1_700_000_000e6 + sec * 1e6);
    }

    private static AuditChecks.Params params() {
        AuditChecks.Params p = new AuditChecks.Params();
        p.visibilitySec = 15;
        p.toleranceSec = 0.5;
        p.retryInitialSec = 1;
        p.retryMultiplier = 2;
        p.retryMaxSec = 30;
        p.releaseBoundSec = 9;
        return p;
    }

    private static Object status(Map<String, Object> r) {
        return r.get("status");
    }

    // ------------------------------------------------------------------ C21

    @Test
    void c21FailsOnAReaperReleaseBelowTheVisibilityTimeout() {
        AuditChecks a = new Trail().insert(E1, 0).claim(E1, "A", 0, 1).reaped(E1, 1, 6, 900).check();
        Map<String, Object> r = a.c21();
        assertThat(status(r)).isEqualTo("FAIL");
        assertThat(r.get("violations")).isEqualTo(1L);
    }

    @Test
    void c21PassesWhenTheReleaseComesAfterTheVisibilityTimeout() {
        AuditChecks a = new Trail().insert(E1, 0).claim(E1, "A", 0, 1).reaped(E1, 1, 16.2, 900).check();
        assertThat(status(a.c21())).isEqualTo("PASS");
    }

    @Test
    void c21MeasuresTheClaimAgeFromTheLastRenewal() {
        // renewed at 10s: a release at 17s is only 7s into the renewed claim
        Trail t = new Trail().insert(E1, 0).claim(E1, "A", 0, 1).renew(E1, "A", 0, 10).reaped(E1, 1, 17, 900);
        assertThat(status(t.check().c21())).isEqualTo("FAIL");
        Trail ok = new Trail().insert(E1, 0).claim(E1, "A", 0, 1).renew(E1, "A", 0, 10).reaped(E1, 1, 25.5, 900);
        assertThat(status(ok.check().c21())).isEqualTo("PASS");
    }

    @Test
    void c21CountsTheReapersBulkDeadLetterButNotAHandlerDeadLetter() {
        // two rows FAILED in one transaction at claim age 4s: the reaper's bulk UPDATE, premature
        Trail bulk = new Trail().insert(E1, 0).insert(E2, 0).claim(E1, "A", 4, 1).claim(E2, "A", 4, 1)
                .deadLettered(E1, 5, 5, 777).deadLettered(E2, 5, 5, 777);
        assertThat(status(bulk.check().c21())).isEqualTo("FAIL");
        // one row FAILED on its own after a handler failure: not a reaper release
        Trail handler = new Trail().insert(E1, 0).claim(E1, "A", 4, 1).deadLettered(E1, 5, 5, 778);
        Map<String, Object> r = handler.check().c21();
        assertThat(status(r)).isEqualTo("PASS");
        assertThat(((Map<?, ?>) r.get("counts")).get("reaperReleases")).isEqualTo(0L);
    }

    @Test
    void aGracefulReleaseIsNotAReaperRelease() {
        AuditChecks a = new Trail().insert(E1, 0).claim(E1, "A", 0, 1).released(E1, 0, 2).check();
        assertThat(status(a.c21())).isEqualTo("PASS");
        assertThat(a.claims).extracting(AuditChecks.Claim::end).containsExactly("released");
    }

    // ------------------------------------------------------------------ C12

    @Test
    void c12FailsWhenAPrematureReapLetsASecondClaimInWhileTheFirstIsEntitled() {
        AuditChecks a = new Trail().insert(E1, 0).claim(E1, "A", 0, 1).reaped(E1, 1, 6, 900).claim(E1, "B", 1, 7).check();
        Map<String, Object> r = a.c12();
        assertThat(status(r)).isEqualTo("FAIL");
        assertThat(((Map<?, ?>) r.get("counts")).get("overlaps")).isEqualTo(1L);
    }

    @Test
    void c12FailsWhenTheOwnerChangesWithoutARelease() {
        AuditChecks a = new Trail().insert(E1, 0).claim(E1, "A", 0, 1).renew(E1, "B", 0, 2).check();
        Map<String, Object> r = a.c12();
        assertThat(status(r)).isEqualTo("FAIL");
        assertThat(((Map<?, ?>) r.get("counts")).get("steals")).isEqualTo(1L);
    }

    @Test
    void c12PassesForSequentialClaims() {
        AuditChecks a = new Trail().insert(E1, 0).claim(E1, "A", 0, 1).reaped(E1, 1, 16.5, 900).claim(E1, "B", 1, 17)
                .retry(E1, 2, 18, 20).claim(E1, "A", 2, 21).published(E1, 2, 22).check();
        assertThat(status(a.c12())).isEqualTo("PASS");
        assertThat(a.claims).hasSize(3);
    }

    // ------------------------------------------------------------------ C15

    @Test
    void c15FailsOnAClaimBeforeNextRetryAt() {
        AuditChecks a = new Trail().insert(E1, 0).claim(E1, "A", 0, 1).retry(E1, 1, 2, 3).claim(E1, "B", 1, 2.2).check();
        assertThat(status(a.c15())).isEqualTo("FAIL");
    }

    @Test
    void c15FailsWhenTheWaitIsShorterThanTheBackoffEvenIfNextRetryAtWasWrittenEarly() {
        // a writer whose clock runs 20s behind writes next_retry_at in the past: claimed at once
        AuditChecks a = new Trail().insert(E1, 0).claim(E1, "A", 0, 30).retry(E1, 2, 31, 13).claim(E1, "B", 2, 31.1)
                .check();
        Map<String, Object> r = a.c15();
        assertThat(status(r)).isEqualTo("FAIL");
        assertThat(r.get("detail").toString()).contains("1 early");
    }

    @Test
    void c15PassesWhenTheRetryWaitsForItsBackoff() {
        AuditChecks a = new Trail().insert(E1, 0).claim(E1, "A", 0, 1).retry(E1, 1, 2, 3).claim(E1, "B", 1, 3.4)
                .retry(E1, 2, 4, 6).claim(E1, "A", 2, 6.1).published(E1, 2, 7).check();
        Map<String, Object> r = a.c15();
        assertThat(status(r)).isEqualTo("PASS");
        assertThat(((Map<?, ?>) r.get("counts")).get("retries")).isEqualTo(2L);
    }

    // ------------------------------------------------------------------ C19

    private static AuditChecks.Params withStop(double stopSec, String instance) {
        AuditChecks.Params p = params();
        long tMs = us(stopSec) / 1000;
        p.faults = List.of(Map.of("type", "stop", "t", tMs, "target", "perflab-ledger-service-3", "instance", instance));
        return p;
    }

    @Test
    void c19FailsWhenAStoppedReplicasRowWaitsForTheReaper() {
        AuditChecks a = new Trail().insert(E1, 0).claim(E1, "A", 0, 1).reaped(E1, 1, 301, 900).check(withStop(2, "A"));
        Map<String, Object> r = a.c19();
        assertThat(status(r)).isEqualTo("FAIL");
        assertThat(r.get("stops")).asList().hasSize(1);
    }

    @Test
    void c19FailsWhenAStoppedReplicasRowIsStillProcessingAtTheEnd() {
        AuditChecks a = new Trail().insert(E1, 0).claim(E1, "A", 0, 1).check(withStop(2, "A"));
        assertThat(status(a.c19())).isEqualTo("FAIL");
    }

    @Test
    void c19PassesWhenTheRowsAreReleasedWithinTheBound() {
        AuditChecks a = new Trail().insert(E1, 0).insert(E2, 0).claim(E1, "A", 0, 1).claim(E2, "A", 0, 1)
                .published(E1, 0, 3).released(E2, 0, 6).check(withStop(2, "A"));
        Map<String, Object> r = a.c19();
        assertThat(status(r)).isEqualTo("PASS");
        assertThat(((Map<?, ?>) r.get("counts")).get("heldRows")).isEqualTo(2L);
    }

    @Test
    void c19IgnoresOtherReplicasAndSkipsWithoutStops() {
        AuditChecks other = new Trail().insert(E1, 0).claim(E1, "B", 0, 1).reaped(E1, 1, 301, 900).check(withStop(2, "A"));
        assertThat(status(other.c19())).isEqualTo("PASS");
        AuditChecks none = new Trail().insert(E1, 0).claim(E1, "A", 0, 1).published(E1, 0, 2).check();
        assertThat(status(none.c19())).isEqualTo("SKIP");
    }

    @Test
    void c19ReadsScaleDownsFromTheFaultLog() {
        AuditChecks.Params p = params();
        p.faults = List.of(Map.of("type", "scale", "t", us(2) / 1000,
                "removed", List.of(Map.of("name", "perflab-ledger-service-4", "instance", "A"))));
        AuditChecks a = new Trail().insert(E1, 0).claim(E1, "A", 0, 1).reaped(E1, 1, 301, 900).check(p);
        assertThat(status(a.c19())).isEqualTo("FAIL");
    }

    // ------------------------------------------------------------------ requeue

    @Test
    void recordsRequeuesAndTheLastFailure() {
        AuditChecks a = new Trail().insert(E1, 0).claim(E1, "A", 0, 1).deadLettered(E1, 1, 2, 555).requeue(E1, 10)
                .claim(E1, "A", 0, 11).published(E1, 0, 12).check();
        assertThat(a.requeued).containsExactly(E1);
        assertThat(a.lastFailureUs.get(E1)).isEqualTo(us(2));
        assertThat(a.failedDuring(E1, List.of(new long[]{us(1) / 1000, us(3) / 1000}))).isTrue();
        assertThat(a.failedDuring(E1, List.of(new long[]{us(5) / 1000, us(6) / 1000}))).isFalse();
    }
}
