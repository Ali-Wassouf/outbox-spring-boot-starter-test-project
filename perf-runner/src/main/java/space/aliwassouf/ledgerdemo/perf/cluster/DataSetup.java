package space.aliwassouf.ledgerdemo.perf.cluster;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import space.aliwassouf.ledgerdemo.perf.sample.Db;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.Random;
import java.util.UUID;

/**
 * Creates and funds the accounts before the measurement window (directly in SQL, so the setup
 * produces no events), preloads PENDING outbox rows (S13), and preloads the topic (S0).
 */
public final class DataSetup {

    /** Every account starts with this balance; C11 replays from it. */
    public static final long OPENING_BALANCE = 10_000_000L;

    private DataSetup() {
    }

    public static List<UUID> accounts(int count, long seed) {
        Random random = new Random(seed);
        List<UUID> ids = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            ids.add(new UUID(random.nextLong(), random.nextLong() & 0x0FFF_FFFF_FFFF_FFFFL | 0x4000_0000_0000_0000L));
        }
        return ids;
    }

    public static void insertAccounts(List<UUID> ids, long balance) throws Exception {
        try (Connection c = Db.connect(Db.LEDGER)) {
            c.setAutoCommit(false);
            Timestamp now = Timestamp.from(Instant.now());
            try (PreparedStatement ps = c.prepareStatement("insert into account (id, owner_name, balance_cents, "
                    + "created_at, updated_at) values (?, ?, ?, ?, ?)")) {
                int i = 0;
                for (UUID id : ids) {
                    ps.setObject(1, id);
                    ps.setString(2, "perf-" + i++);
                    ps.setLong(3, balance);
                    ps.setTimestamp(4, now);
                    ps.setTimestamp(5, now);
                    ps.addBatch();
                    if (i % 2000 == 0) {
                        ps.executeBatch();
                    }
                }
                ps.executeBatch();
            }
            c.commit();
        }
    }

    /** A preload group: {@code rows} versions spread evenly over {@code accounts} (S23 mixes a deep and a wide one). */
    public record Group(List<UUID> accounts, long rows) {
    }

    /**
     * S13: {@code rows} PENDING deposits of 100 cents spread over the accounts, with matching
     * account_transaction rows, aggregate counters and balances, as if they had been published.
     */
    public static void preloadOutbox(List<UUID> accounts, long rows, int partitionCount) throws Exception {
        preloadOutbox(List.of(new Group(accounts, rows)), partitionCount);
    }

    /**
     * S23: several groups at once, each with its own depth per account (200k versions over 10
     * accounts next to 100k over 100k accounts), so the claim query sees a backlog concentrated on a
     * few aggregates. Versions of one account are created 1ms apart from an hour ago, so a deep
     * account's later versions sort among the other accounts' heads (claim order is created_at, id).
     */
    public static void preloadOutbox(List<Group> groups, int partitionCount) throws Exception {
        try (Connection c = Db.connect(Db.LEDGER)) {
            c.setAutoCommit(false);
            Db.exec(c, "create temp table perf_accounts (id uuid primary key, pkey int, n int) on commit drop");
            try (PreparedStatement ps = c.prepareStatement("insert into perf_accounts values (?, ?, ?)")) {
                int batched = 0;
                for (Group g : groups) {
                    int perAccount = (int) Math.max(1, g.rows() / g.accounts().size());
                    for (UUID id : g.accounts()) {
                        ps.setObject(1, id);
                        ps.setInt(2, Math.floorMod(id.toString().hashCode(), partitionCount));
                        ps.setInt(3, perAccount);
                        ps.addBatch();
                        if (++batched % 5000 == 0) {
                            ps.executeBatch();
                        }
                    }
                }
                ps.executeBatch();
            }
            Db.exec(c, "insert into account (id, owner_name, balance_cents, created_at, updated_at) "
                    + "select id, 'perf', " + OPENING_BALANCE + " + 100 * n, localtimestamp, localtimestamp "
                    + "from perf_accounts");
            Db.exec(c, "create temp table perf_tx on commit drop as select gen_random_uuid() as tx, a.id as account, "
                    + "a.pkey, v, localtimestamp - interval '1 hour' + (v * interval '1 millisecond') as created "
                    + "from perf_accounts a, generate_series(1, a.n) v");
            Db.exec(c, "insert into account_transaction (id, account_id, type, amount_cents, resulting_balance_cents, "
                    + "created_at) select tx, account, 'DEPOSIT', 100, " + OPENING_BALANCE + " + 100 * v, created from perf_tx");
            Db.exec(c, "insert into outbox_event (id, aggregate_type, aggregate_id, aggregate_version, event_type, payload, "
                    + "headers, status, attempts, occurred_at, created_at, updated_at, partition_key, is_head) "
                    + "select gen_random_uuid(), 'Account', account::text, v, 'AccountTransactionRecorded', "
                    + "json_build_object('transactionId', tx, 'accountId', account, 'type', 'DEPOSIT', 'amountCents', 100, "
                    + "'resultingBalanceCents', " + OPENING_BALANCE + " + 100 * v, 'occurredAt', "
                    + "to_char(created, 'YYYY-MM-DD\"T\"HH24:MI:SS.MS\"Z\"'))::text, "
                    + "json_build_object('business_tx_id', tx)::text, 'PENDING', 0, created, created, created, pkey, "
                    // Versions start at 1 on accounts with no other event: version 1 is each one's head.
                    + "v = 1 from perf_tx");
            Db.exec(c, "insert into outbox_aggregate_sequence (aggregate_type, aggregate_id, last_version) "
                    + "select 'Account', id::text, n from perf_accounts");
            c.commit();
            Db.exec(c, "analyze outbox_event");
        }
    }

    /** S0: {@code messages} records on account-events in the wire format, versions 1..n per account. */
    public static void preloadTopic(List<UUID> accounts, long messages) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.LINGER_MS_CONFIG, 20);
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 256 * 1024);
        props.put(ProducerConfig.ACKS_CONFIG, "1");
        long[] versions = new long[accounts.size()];
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (long i = 0; i < messages; i++) {
                int a = (int) (i % accounts.size());
                UUID account = accounts.get(a);
                long v = ++versions[a];
                UUID tx = UUID.randomUUID();
                String json = "{\"transactionId\":\"" + tx + "\",\"accountId\":\"" + account
                        + "\",\"type\":\"DEPOSIT\",\"amountCents\":100,\"resultingBalanceCents\":" + (OPENING_BALANCE + 100 * v)
                        + ",\"occurredAt\":\"" + Instant.now() + "\"}";
                ProducerRecord<String, String> record = new ProducerRecord<>("account-events", account.toString(), json);
                record.headers().add("outbox_event_id", UUID.randomUUID().toString().getBytes(StandardCharsets.UTF_8));
                record.headers().add("aggregate_version", String.valueOf(v).getBytes(StandardCharsets.UTF_8));
                record.headers().add("business_tx_id", tx.toString().getBytes(StandardCharsets.UTF_8));
                producer.send(record);
            }
            producer.flush();
        }
    }
}
