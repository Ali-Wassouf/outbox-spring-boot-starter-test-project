package space.aliwassouf.ledgerdemo.perf.analysis;

import org.junit.jupiter.api.Test;
import space.aliwassouf.ledgerdemo.perf.load.RequestRecord;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class InvariantCheckerTest {

    private static RequestRecord request(int status, boolean lockFailure) {
        return new RequestRecord("deposit", 0, 0, 1, status, new String[0], lockFailure, "nginx", null);
    }

    private static InvariantChecker.Input input(DbSnapshot db) {
        InvariantChecker.Input in = new InvariantChecker.Input();
        in.db = db;
        in.checked = Set.of("C1", "C2", "C9", "C12", "C15", "C19", "C21", "C22");
        return in;
    }

    @Test
    void c9IgnoresGatewayErrorsAndTransportErrorsButNotApplicationErrors() {
        InvariantChecker.Input in = input(new DbSnapshot());
        in.requests = List.of(request(502, false), request(504, false), request(-1, false), request(503, true),
                request(200, false));
        Map<String, Object> c9 = new InvariantChecker(in).check().get("C9");
        assertThat(c9.get("status")).isEqualTo("PASS");
        assertThat(((Map<?, ?>) c9.get("counts")).get("gatewayErrors")).isEqualTo(2L);
        assertThat(((Map<?, ?>) c9.get("counts")).get("serverErrors")).isEqualTo(0L);

        for (RequestRecord bad : List.of(request(500, false), request(503, false))) {
            InvariantChecker.Input failing = input(new DbSnapshot());
            failing.requests = List.of(request(502, false), bad);
            Map<String, Object> r = new InvariantChecker(failing).check().get("C9");
            assertThat(r.get("status")).as("status " + bad.status()).isEqualTo("FAIL");
            assertThat(((Map<?, ?>) r.get("counts")).get("serverErrors")).isEqualTo(1L);
        }
    }

    @Test
    void auditInvariantsSkipWithoutTheAuditTrigger() {
        Map<String, Map<String, Object>> r = new InvariantChecker(input(new DbSnapshot())).check();
        for (String id : List.of("C12", "C15", "C19", "C21")) {
            assertThat(r.get(id).get("status")).as(id).isEqualTo("SKIP");
        }
    }

    @Test
    void auditInvariantsRunFromTheSnapshotsAuditTrail() {
        DbSnapshot db = new DbSnapshot();
        db.auditEnabled = true;
        UUID e = UUID.randomUUID();
        long t0 = 1_700_000_000_000_000L;
        db.audit.add(new DbSnapshot.Audit(1, e, 'I', null, "PENDING", 0, null, 0, 0, "a", 1, t0, 1));
        db.audit.add(new DbSnapshot.Audit(2, e, 'U', "PENDING", "PROCESSING", 0, "A", t0 + 1_000_000, 0, "a", 1,
                t0 + 1_000_000, 2));
        db.audit.add(new DbSnapshot.Audit(3, e, 'U', "PROCESSING", "PENDING", 1, null, 0, 0, "a", 1, t0 + 3_000_000, 3));
        InvariantChecker.Input in = input(db);
        in.audit.visibilitySec = 15;
        Map<String, Map<String, Object>> r = new InvariantChecker(in).check();
        assertThat(r.get("C21").get("status")).isEqualTo("FAIL");
        assertThat(r.get("C12").get("status")).isEqualTo("PASS");
    }

    @Test
    void c1AcceptsADeadLetterDuringAnInjectedKafkaOutageAndCountsRequeuedDeliveries() {
        long hostMs = 1_700_000_000_000L;
        UUID tx1 = UUID.randomUUID();
        UUID tx2 = UUID.randomUUID();
        UUID ev1 = UUID.randomUUID();
        UUID ev2 = UUID.randomUUID();
        UUID account = UUID.randomUUID();
        DbSnapshot db = new DbSnapshot();
        db.auditEnabled = true;
        db.tx.add(new DbSnapshot.Tx(tx1, account, 1, "DEPOSIT", 100, 100, hostMs));
        db.tx.add(new DbSnapshot.Tx(tx2, account, 2, "DEPOSIT", 100, 200, hostMs));
        db.oe.add(new DbSnapshot.Oe(ev1, account.toString(), 1, "FAILED", 5, tx1, hostMs, hostMs));
        db.oe.add(new DbSnapshot.Oe(ev2, account.toString(), 2, "PUBLISHED", 0, tx2, hostMs, hostMs));
        db.re.add(new DbSnapshot.Re(1, ev2, tx2, account, 2, "DEPOSIT", 100, 200, hostMs, hostMs, "APPLIED"));
        long us = hostMs * 1000;
        // ev1: dead-lettered 10s into the outage; ev2: dead-lettered, requeued after it, then published
        db.audit.add(new DbSnapshot.Audit(1, ev1, 'U', "PENDING", "PROCESSING", 4, "A", us + 9_000_000, 0, "a", 1,
                us + 9_000_000, 10));
        db.audit.add(new DbSnapshot.Audit(2, ev1, 'U', "PROCESSING", "FAILED", 5, null, 0, 0, "a", 1, us + 10_000_000, 11));
        db.audit.add(new DbSnapshot.Audit(3, ev2, 'U', "PENDING", "PROCESSING", 4, "A", us + 9_000_000, 0, "a", 2,
                us + 9_000_000, 12));
        db.audit.add(new DbSnapshot.Audit(4, ev2, 'U', "PROCESSING", "FAILED", 5, null, 0, 0, "a", 2, us + 11_000_000, 13));
        db.audit.add(new DbSnapshot.Audit(5, ev2, 'U', "FAILED", "PENDING", 0, null, 0, 0, "a", 2, us + 70_000_000, 14));
        db.audit.add(new DbSnapshot.Audit(6, ev2, 'U', "PENDING", "PROCESSING", 0, "A", us + 71_000_000, 0, "a", 2,
                us + 71_000_000, 15));
        db.audit.add(new DbSnapshot.Audit(7, ev2, 'U', "PROCESSING", "PUBLISHED", 0, null, 0, 0, "a", 2, us + 72_000_000, 16));

        InvariantChecker.Input without = input(db);
        assertThat(new InvariantChecker(without).check().get("C1").get("status"))
                .as("no outage in the fault log: the dead letter has no cause").isEqualTo("FAIL");

        InvariantChecker.Input in = input(db);
        in.faults = List.of(Map.of("type", "cut", "target", "kafka", "t", hostMs, "end", hostMs + 60_000));
        Map<String, Object> c1 = new InvariantChecker(in).check().get("C1");
        assertThat(c1.get("status")).isEqualTo("PASS");
        assertThat(((Map<?, ?>) c1.get("counts")).get("failedOutage")).isEqualTo(1L);
        assertThat(((Map<?, ?>) c1.get("counts")).get("requeuedDelivered")).isEqualTo(1L);
    }

    private static Map<String, Object> node(String container, long t, Integer start, Integer end) {
        Map<String, Object> m = new HashMap<>();
        m.put("container", container);
        m.put("name", container);
        m.put("t", t);
        m.put("partitionStart", start);
        m.put("partitionEnd", end);
        return m;
    }

    /** a and b split 64 partitions; c joins at {@code joinSec}; for 3s from {@code gapSec} partitions 48-63 are unowned. */
    private static Map<String, Object> c8(long joinSec, long gapSec) {
        InvariantChecker.Input in = input(new DbSnapshot());
        in.checked = Set.of("C8");
        in.refreshSec = 1;
        in.heartbeatTimeoutSec = 2;   // settle = 1 + 2 + 5 = 8s
        in.runStartMs = 0;
        List<Map<String, Object>> samples = new ArrayList<>();
        for (long sec = 0; sec < 60; sec++) {
            long t = sec * 1000;
            boolean gap = sec >= gapSec && sec < gapSec + 3;
            if (sec < joinSec) {
                samples.add(node("a", t, 0, 31));
                samples.add(node("b", t, 32, gap ? 47 : 63));
            } else {
                samples.add(node("a", t, 0, 15));
                samples.add(node("b", t, 16, 31));
                samples.add(node("c", t, 32, gap ? 47 : 63));
            }
        }
        in.nodeSamples = samples;
        return new InvariantChecker(in).check().get("C8");
    }

    @Test
    void c8GivesALateJoiningReplicaTheSameSettleTimeAsAFault() {
        // c joins at 30s, long after the start-up settle window; the rebalance gap right after is expected
        assertThat(c8(30, 30).get("status")).isEqualTo("PASS");
        // the same gap well after c joined is a real coverage hole
        assertThat(c8(30, 45).get("status")).isEqualTo("FAIL");
    }

    @Test
    void c8CarriesAMissedSampleForwardUntilTheHeartbeatWouldExpire() {
        InvariantChecker.Input in = input(new DbSnapshot());
        in.checked = Set.of("C8");
        in.refreshSec = 1;
        in.heartbeatTimeoutSec = 2;
        in.runStartMs = 0;
        List<Map<String, Object>> samples = new ArrayList<>();
        for (long sec = 0; sec < 60; sec++) {
            long t = sec * 1000;
            samples.add(node("a", t, 0, 31));
            Map<String, Object> b = node("b", t, 32, 63);
            if (sec == 30 || sec == 31) {          // two missed samples: within the 2s heartbeat timeout
                b.put("down", true);
            }
            samples.add(b);
        }
        in.nodeSamples = samples;
        assertThat(new InvariantChecker(in).check().get("C8").get("status")).isEqualTo("PASS");

        for (long sec = 40; sec < 45; sec++) {      // five in a row: b really is gone
            samples.get((int) (sec * 2 + 1)).put("down", true);
        }
        assertThat(new InvariantChecker(in).check().get("C8").get("status")).isEqualTo("FAIL");
    }

    @Test
    void c8CarriesAReplicaWithNoSampleInATickForward() {
        InvariantChecker.Input in = input(new DbSnapshot());
        in.checked = Set.of("C8");
        in.refreshSec = 1;
        in.heartbeatTimeoutSec = 2;
        in.runStartMs = 0;
        List<Map<String, Object>> samples = new ArrayList<>();
        for (long sec = 0; sec < 60; sec++) {
            samples.add(node("a", sec * 1000, 0, 31));
            if (sec != 30 && sec != 31) {           // no sample of b at all in two ticks: the sampler lagged
                samples.add(node("b", sec * 1000, 32, 63));
            }
        }
        in.nodeSamples = samples;
        assertThat(new InvariantChecker(in).check().get("C8").get("status")).isEqualTo("PASS");

        samples.removeIf(s -> "b".equals(s.get("container")) && ((Number) s.get("t")).longValue() >= 40_000
                && ((Number) s.get("t")).longValue() < 45_000);   // five seconds without b: past its heartbeat
        assertThat(new InvariantChecker(in).check().get("C8").get("status")).isEqualTo("FAIL");
    }

    @Test
    void c8GivesAReplicaThatRejoinsAfterALongAbsenceTheSettleTimeOfAJoin() {
        InvariantChecker.Input in = input(new DbSnapshot());
        in.checked = Set.of("C8");
        in.refreshSec = 1;
        in.heartbeatTimeoutSec = 2;   // settle = 8s
        in.runStartMs = 0;
        List<Map<String, Object>> samples = new ArrayList<>();
        for (long sec = 0; sec < 80; sec++) {
            long t = sec * 1000;
            if (sec < 20 || sec >= 40) {
                boolean handover = sec >= 40 && sec < 43;   // b is back; a shrank first, b takes its range a moment later
                samples.add(node("a", t, 0, 31));
                samples.add(node("b", t, handover ? null : 32, handover ? null : 63));
            } else {
                samples.add(node("a", t, 0, 63));          // b down for 20s: a owns everything
                Map<String, Object> b = node("b", t, null, null);
                b.put("down", true);
                samples.add(b);
            }
        }
        in.nodeSamples = samples;
        assertThat(new InvariantChecker(in).check().get("C8").get("status")).isEqualTo("PASS");
    }

    @Test
    void c8ExcusesTheStartUpSplitBeforeTheLoadStarts() {
        InvariantChecker.Input in = input(new DbSnapshot());
        in.checked = Set.of("C8");
        in.refreshSec = 1;
        in.heartbeatTimeoutSec = 2;   // settle = 8s
        in.runStartMs = 10_000;       // sampling starts 4s earlier, as in S19
        List<Map<String, Object>> samples = new ArrayList<>();
        for (long sec = 6; sec < 60; sec++) {
            long t = sec * 1000;
            boolean converging = sec == 7;   // replica a still on the old split for one sample
            samples.add(node("a", t, converging ? 40 : 0, 31));
            samples.add(node("b", t, 32, 63));
        }
        in.nodeSamples = samples;
        assertThat(new InvariantChecker(in).check().get("C8").get("status")).isEqualTo("PASS");
    }

    @Test
    void c8ExcusesTheStartUpSplitWhenTheFirstSampleIsNotOnAWholeSecond() {
        // S19, 13 Dec: the first sample at x.291 s fell in the tick labelled x.000, which started
        // before the start-up window and so counted as settled.
        InvariantChecker.Input in = input(new DbSnapshot());
        in.checked = Set.of("C8");
        in.refreshSec = 1;
        in.heartbeatTimeoutSec = 2;   // settle = 8s
        in.runStartMs = 10_000;
        List<Map<String, Object>> samples = new ArrayList<>();
        for (long sec = 6; sec < 60; sec++) {
            long t = sec * 1000 + 291;
            boolean converging = sec == 6;   // only half the range owned in the very first sample
            samples.add(node("a", t, converging ? 40 : 0, 31));
            samples.add(node("b", t, 32, 63));
        }
        in.nodeSamples = samples;
        assertThat(new InvariantChecker(in).check().get("C8").get("status")).isEqualTo("PASS");
    }

    @Test
    void c8StillCatchesAGapAfterTheStartUpHasSettled() {
        InvariantChecker.Input in = input(new DbSnapshot());
        in.checked = Set.of("C8");
        in.refreshSec = 1;
        in.heartbeatTimeoutSec = 2;
        in.runStartMs = 10_000;
        List<Map<String, Object>> samples = new ArrayList<>();
        for (long sec = 6; sec < 60; sec++) {
            long t = sec * 1000;
            samples.add(node("a", t, sec == 40 ? 10 : 0, 31));
            samples.add(node("b", t, 32, 63));
        }
        in.nodeSamples = samples;
        assertThat(new InvariantChecker(in).check().get("C8").get("status")).isEqualTo("FAIL");
    }

    /**
     * S19, 13 Dec: the Mac swapped the Docker VM out and every replica froze at once for 11s. Afterwards
     * a heartbeat was late and the ranges re-split (a gap, then an overlap). With no replica answering
     * at all, that's the environment, not the relay: excused, and named in the detail.
     */
    private static InvariantChecker.Input stalledStack(long stallFromSec, long stallSec, long splitAtSec) {
        InvariantChecker.Input in = input(new DbSnapshot());
        in.checked = Set.of("C8");
        in.refreshSec = 1;
        in.heartbeatTimeoutSec = 2;   // settle = 8s
        in.runStartMs = 0;
        List<Map<String, Object>> samples = new ArrayList<>();
        for (long sec = 0; sec < 80; sec++) {
            long t = sec * 1000 + 500;
            boolean frozen = sec >= stallFromSec && sec < stallFromSec + stallSec;
            Map<String, Object> a = node("a", t, sec == splitAtSec ? 10 : 0, 31);
            Map<String, Object> b = node("b", t, 32, 63);
            if (frozen) {
                a.put("down", true);
                b.put("down", true);
            } else if (sec == stallFromSec + stallSec) {
                b.put("heartbeatAgeMs", (stallSec + 1) * 1000);   // b's heartbeat waited out the freeze
            }
            samples.add(a);
            samples.add(b);
        }
        in.nodeSamples = samples;
        return in;
    }

    @Test
    void c8ExcusesAStallWhereNoReplicaAnswersAndNamesIt() {
        Map<String, Object> c8 = new InvariantChecker(stalledStack(30, 11, 42)).check().get("C8");
        assertThat(c8.get("status")).isEqualTo("PASS");
        // 11 frozen samples: 12s from the last answer before to the first one after
        assertThat((String) c8.get("detail")).contains("environment stall").contains("12s from 29s");
        assertThat(((Map<?, ?>) c8.get("counts")).get("stallSec")).isEqualTo(12L);
    }

    @Test
    void c8StillCatchesAGapLongAfterAStall() {
        Map<String, Object> c8 = new InvariantChecker(stalledStack(30, 11, 70)).check().get("C8");
        assertThat(c8.get("status")).isEqualTo("FAIL");
    }

    @Test
    void c8DoesNotCallTwoSecondsOfSilenceAStall() {
        // two missed rounds (3s between answers) are a slow sampler, not a stall: the split right after still fails.
        Map<String, Object> c8 = new InvariantChecker(stalledStack(30, 2, 33)).check().get("C8");
        assertThat(c8.get("status")).isEqualTo("FAIL");
        assertThat(String.valueOf(c8.get("offenders"))).contains("partitions not covered");
        assertThat((String) c8.get("detail")).doesNotContain("environment stall");
    }

    @Test
    void c22IsSkippedWithoutTheHeadColumn() {
        Map<String, Map<String, Object>> r = new InvariantChecker(input(new DbSnapshot())).check();
        assertThat(r.get("C22").get("status")).isEqualTo("SKIP");
    }

    @Test
    void c22PassesWhenEveryUnfinishedAggregateHasItsHeadAndNamesEachBrokenOne() {
        DbSnapshot ok = new DbSnapshot();
        ok.headColumn = true;
        assertThat(new InvariantChecker(input(ok)).check().get("C22").get("status")).isEqualTo("PASS");

        DbSnapshot broken = new DbSnapshot();
        broken.headColumn = true;
        broken.brokenHeads.add(new Object[] {"acc-1", 3L, 0L, 4L, -1L});
        broken.brokenHeads.add(new Object[] {"acc-2", 2L, 1L, 1L, 2L});
        Map<String, Object> c22 = new InvariantChecker(input(broken)).check().get("C22");
        assertThat(c22.get("status")).isEqualTo("FAIL");
        assertThat(c22.get("offenders").toString()).contains("no head among 3 unfinished events")
                .contains("head on v2, lowest unfinished is v1");
    }
}
