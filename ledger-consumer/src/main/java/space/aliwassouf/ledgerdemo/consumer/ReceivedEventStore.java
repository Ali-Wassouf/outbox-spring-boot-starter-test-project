package space.aliwassouf.ledgerdemo.consumer;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import space.aliwassouf.ledgerdemo.perf.instrumentation.Trace;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Applies the ordering rule per account (finding T3) on the message contract's {@code account_seq}:
 * {@code == last + 1} apply, {@code <= last} duplicate, {@code > last + 1} gap (the events in
 * between were dead-lettered, so they must be FAILED in the outbox; perf-runner checks that).
 * Every delivery is stored, duplicates included, so duplicates can be counted (finding T6).
 */
@Component
public class ReceivedEventStore {

    /** {@code seq} is the contract's account_seq; {@code version} the library's aggregate_version header, if any. */
    public record Delivery(UUID outboxEventId, UUID businessTxId, UUID accountId, long seq, Long version, Long sequenceNumber,
            String type, long amountCents, long resultingBalanceCents, Instant occurredAt, Instant kafkaTs,
            Instant receivedAt, int partition, long offset) {
    }

    private static final class State {
        long lastVersion;
        long applied;
        long duplicates;
        long gaps;
        long gapVersions;
    }

    private final JdbcTemplate jdbc;

    public ReceivedEventStore(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @Transactional
    public void record(List<Delivery> deliveries) {
        Map<UUID, State> states = load(deliveries);
        List<Object[]> rows = new ArrayList<>(deliveries.size());
        String thread = Thread.currentThread().getName();
        for (Delivery d : deliveries) {
            State s = states.get(d.accountId());
            String outcome;
            if (d.seq() == s.lastVersion + 1) {
                outcome = "APPLIED";
                s.applied++;
                s.lastVersion = d.seq();
            } else if (d.seq() <= s.lastVersion) {
                outcome = "DUPLICATE";
                s.duplicates++;
            } else {
                outcome = "GAP";
                s.gaps++;
                s.gapVersions += d.seq() - s.lastVersion - 1;
                s.applied++;
                s.lastVersion = d.seq();
            }
            rows.add(new Object[]{d.outboxEventId(), d.businessTxId(), d.accountId(), d.seq(), d.version(), d.sequenceNumber(),
                    d.type(), d.amountCents(), d.resultingBalanceCents(), Timestamp.from(d.occurredAt()),
                    d.kafkaTs() == null ? null : Timestamp.from(d.kafkaTs()), Timestamp.from(d.receivedAt()),
                    outcome, d.partition(), d.offset(), thread});
            String account = d.accountId().toString();
            if (!outcome.equals("APPLIED") || Trace.sampled(account)) {
                Trace.entry(outcome.equals("APPLIED") ? "RECEIVED" : outcome).id(d.outboxEventId()).agg(account)
                        .version(d.version() == null ? d.seq() : d.version()).put("seq", d.seq()).btx(d.businessTxId()).put("p", d.partition())
                        .put("kts", d.kafkaTs() == null ? null : d.kafkaTs().toEpochMilli()).emit();
            }
        }
        jdbc.batchUpdate("insert into received_event (outbox_event_id, business_tx_id, account_id, account_seq, "
                + "aggregate_version, sequence_number, type, amount_cents, resulting_balance_cents, occurred_at, kafka_ts, "
                + "received_at, outcome, kafka_partition, kafka_offset, consumer_thread) "
                + "values (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", rows);
        List<Object[]> upserts = new ArrayList<>(states.size());
        for (Map.Entry<UUID, State> e : states.entrySet()) {
            State s = e.getValue();
            upserts.add(new Object[]{e.getKey(), s.lastVersion, s.applied, s.duplicates, s.gaps, s.gapVersions});
        }
        jdbc.batchUpdate("insert into account_state (account_id, last_seq, applied, duplicates, gaps, gap_versions) "
                + "values (?,?,?,?,?,?) on conflict (account_id) do update set last_seq = excluded.last_seq, "
                + "applied = excluded.applied, duplicates = excluded.duplicates, gaps = excluded.gaps, "
                + "gap_versions = excluded.gap_versions", upserts);
    }

    private Map<UUID, State> load(List<Delivery> deliveries) {
        Map<UUID, State> states = new LinkedHashMap<>();
        for (Delivery d : deliveries) {
            states.computeIfAbsent(d.accountId(), id -> new State());
        }
        UUID[] ids = states.keySet().toArray(UUID[]::new);
        Map<UUID, State> found = new HashMap<>();
        jdbc.query(con -> {
            var ps = con.prepareStatement("select account_id, last_seq, applied, duplicates, gaps, gap_versions "
                    + "from account_state where account_id = any(?) for update");
            ps.setArray(1, con.createArrayOf("uuid", ids));
            return ps;
        }, rs -> {
            State s = new State();
            s.lastVersion = rs.getLong(2);
            s.applied = rs.getLong(3);
            s.duplicates = rs.getLong(4);
            s.gaps = rs.getLong(5);
            s.gapVersions = rs.getLong(6);
            found.put(rs.getObject(1, UUID.class), s);
        });
        states.putAll(found);
        return states;
    }
}
