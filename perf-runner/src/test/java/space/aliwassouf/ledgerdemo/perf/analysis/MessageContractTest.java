package space.aliwassouf.ledgerdemo.perf.analysis;

import org.junit.jupiter.api.Test;
import space.aliwassouf.ledgerdemo.perf.adapter.Feature;
import space.aliwassouf.ledgerdemo.perf.adapter.OutboxAdapters;
import space.aliwassouf.ledgerdemo.perf.adapter.TestAdapters;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * C1, C2, C3, C5 and C11 judged on the message contract (business_tx_id, account_id, account_seq)
 * and the adapter's normalised rows, and the library-specific checks skipped by feature.
 */
class MessageContractTest {

    private static final long T = 1_700_000_000_000L;
    private final UUID account = UUID.randomUUID();

    private InvariantChecker.Input input(DbSnapshot db) {
        InvariantChecker.Input in = new InvariantChecker.Input();
        in.db = db;
        in.checked = Set.copyOf(InvariantChecker.NAMES.keySet());
        in.openingBalance = 0;
        return in;
    }

    /** seq 1..n deposits of 100 on one account; the library's own version is 10x the seq, to keep the two apart. */
    private DbSnapshot ledger(int n, String... statuses) {
        DbSnapshot db = new DbSnapshot();
        for (int seq = 1; seq <= n; seq++) {
            UUID tx = UUID.randomUUID();
            db.tx.add(new DbSnapshot.Tx(tx, account, seq, "DEPOSIT", 100, 100L * seq, T));
            if (statuses.length >= seq && statuses[seq - 1] != null) {
                db.oe.add(new DbSnapshot.Oe(UUID.randomUUID(), account.toString(), 10L * seq, statuses[seq - 1], 0, tx, T, T));
            }
        }
        db.balances.put(account, 100L * n);
        return db;
    }

    private void receive(DbSnapshot db, int seq, UUID eventId) {
        DbSnapshot.Tx t = db.tx.get(seq - 1);
        db.re.add(new DbSnapshot.Re(db.re.size() + 1, eventId, t.id(), account, seq, "DEPOSIT", 100, 100L * seq, T, T,
                "APPLIED"));
    }

    @Test
    void orderIsJudgedOnAccountSeqNotOnTheLibrarysVersion() {
        DbSnapshot db = ledger(3, "PUBLISHED", "FAILED", "PUBLISHED");
        receive(db, 1, UUID.randomUUID());
        receive(db, 3, UUID.randomUUID()); // seq 2 is FAILED in the outbox: a documented gap
        InvariantChecker.Input in = input(db);
        in.poisonTxIds = Set.of(db.tx.get(1).id().toString());
        Map<String, Map<String, Object>> r = new InvariantChecker(in).check();
        assertThat(r.get("C3").get("status")).isEqualTo("PASS");
        assertThat(r.get("C5").get("status")).isEqualTo("PASS");
        assertThat(r.get("C1").get("status")).isEqualTo("PASS");
        assertThat(r.get("C11").get("status")).as(String.valueOf(r.get("C11"))).isEqualTo("PASS");

        DbSnapshot stuck = ledger(3, "PUBLISHED", "PENDING", "PUBLISHED");
        receive(stuck, 1, UUID.randomUUID());
        receive(stuck, 3, UUID.randomUUID());
        Map<String, Object> c3 = new InvariantChecker(input(stuck)).check().get("C3");
        assertThat(c3.get("status")).isEqualTo("FAIL");
        assertThat(String.valueOf(c3.get("offenders"))).contains("gap at v2 before v3 but v2 is PENDING");
    }

    @Test
    void anOlderSeqAfterANewerOneFailsC3AndC5() {
        DbSnapshot db = ledger(2, "PUBLISHED", "PUBLISHED");
        receive(db, 2, UUID.randomUUID());
        receive(db, 1, UUID.randomUUID());
        Map<String, Map<String, Object>> r = new InvariantChecker(input(db)).check();
        assertThat(r.get("C3").get("status")).isEqualTo("FAIL");
        assertThat(r.get("C5").get("status")).isEqualTo("FAIL");
    }

    @Test
    void aLibraryThatDeletesDeliveredRowsIsNotChargedWithLossButOneThatKeepsThemIs() {
        DbSnapshot db = ledger(2, null, "PENDING"); // seq 1 delivered and its row deleted; seq 2 stuck
        receive(db, 1, null);                       // no event id header: the library sends none
        InvariantChecker.Input deleting = input(db);
        deleting.adapter = TestAdapters.claiming(Feature.PER_AGGREGATE_ORDER);
        Map<String, Object> c1 = new InvariantChecker(deleting).check().get("C1");
        assertThat(c1.get("violations")).isEqualTo(1L);
        assertThat(String.valueOf(c1.get("offenders"))).contains("never received, outbox status PENDING");
        assertThat(((Map<?, ?>) c1.get("counts")).get("received")).isEqualTo(1L);

        InvariantChecker.Input keeping = input(db);
        keeping.adapter = OutboxAdapters.defaultAdapter();
        Map<String, Object> strict = new InvariantChecker(keeping).check().get("C1");
        assertThat(strict.get("violations")).isEqualTo(2L);
        assertThat(String.valueOf(strict.get("offenders"))).contains("has no outbox row: lost");
    }

    @Test
    void everyLibrarySpecificCheckIsASkipWithItsReasonWhenTheFeatureIsMissing() {
        DbSnapshot db = ledger(1, "PUBLISHED");
        receive(db, 1, UUID.randomUUID());
        db.auditEnabled = true;
        InvariantChecker.Input in = input(db);
        in.adapter = TestAdapters.claiming();
        in.nodeSamples = List.of(Map.of("t", T, "container", "a"));
        Map<String, Map<String, Object>> r = new InvariantChecker(in).check();
        for (String id : List.of("C3", "C5", "C6", "C7", "C8", "C10", "C12", "C15", "C19", "C21", "C22")) {
            assertThat(r.get(id).get("status")).as(id).isEqualTo("SKIP");
            assertThat(String.valueOf(r.get(id).get("detail"))).as(id).startsWith("test-library");
        }
        assertThat(String.valueOf(r.get("C6").get("detail"))).contains("ATTEMPTS");
        for (String id : List.of("C1", "C2", "C9", "C11")) {
            assertThat(r.get(id).get("status")).as(id).isEqualTo("PASS");
        }
    }

    @Test
    void c10NeedsEitherTheInstanceTableOrCleanup() {
        assertThat(InvariantChecker.unsupportedReason(TestAdapters.claiming(Feature.CLEANUP), "C10")).isNull();
        assertThat(InvariantChecker.unsupportedReason(TestAdapters.claiming(Feature.PARTITIONS), "C10")).isNull();
        assertThat(InvariantChecker.unsupportedReason(TestAdapters.claiming(), "C10")).contains("neither");
        assertThat(InvariantChecker.unsupportedReason(OutboxAdapters.defaultAdapter(), "C22")).isNull();
    }
}
