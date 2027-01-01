package space.aliwassouf.ledgerdemo.perf.sample;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class ClaimQueryProbeTest {

    @Test
    void fillsTheParametersOfANormalizedClaimStatementFromTheirContext() {
        String q = "/* outbox_claim */ select e.* from outbox_event e where e.status = $1 "
                + "and (e.next_retry_at is null or e.next_retry_at <= $2) and e.partition_key between $3 and $4 "
                + "and not exists (select 1 from outbox_event o where o.aggregate_type = e.aggregate_type "
                + "and o.aggregate_version < e.aggregate_version and o.status in ($5, $6)) "
                + "order by e.created_at, e.id limit $7 for update skip locked";
        String filled = ClaimQueryProbe.fill(q, 50, 64);
        assertThat(filled).contains("e.status = 'PENDING'", "e.next_retry_at <= localtimestamp",
                "between 0 and 63", "in ('PENDING', 'PROCESSING')", "limit 50");
        assertThat(filled).doesNotContain("$");
    }

    @Test
    void givesUpOnAParameterItCannotPlace() {
        assertThat(ClaimQueryProbe.fill("/* outbox_claim */ select coalesce($1, 2)", 50, 64)).isNull();
        assertThat(ClaimQueryProbe.fill("/* outbox_claim */ select 1", 50, 64)).isEqualTo("/* outbox_claim */ select 1");
    }
}
