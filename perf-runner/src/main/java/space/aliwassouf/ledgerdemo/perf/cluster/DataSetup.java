package space.aliwassouf.ledgerdemo.perf.cluster;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import space.aliwassouf.ledgerdemo.perf.adapter.OutboxAdapter;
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
 * produces no events), preloads PENDING outbox rows through the adapter (S13), and preloads the
 * topic in the message contract's format (S0).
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
     * account_transaction rows, the library's counters and balances, as if they had been published.
     */
    public static void preloadOutbox(OutboxAdapter adapter, List<UUID> accounts, long rows, int partitionCount)
            throws Exception {
        preloadOutbox(adapter, List.of(new Group(accounts, rows)), partitionCount);
    }

    /**
     * S23: several groups at once, each with its own depth per account (200k versions over 10
     * accounts next to 100k over 100k accounts), so the claim query sees a backlog concentrated on a
     * few aggregates. The rows are the library's own, so the adapter writes them (PRELOAD).
     */
    public static void preloadOutbox(OutboxAdapter adapter, List<Group> groups, int partitionCount) throws Exception {
        List<OutboxAdapter.PreloadGroup> preload = new ArrayList<>();
        for (Group g : groups) {
            preload.add(new OutboxAdapter.PreloadGroup(g.accounts(), g.rows()));
        }
        try (Connection c = Db.connect(Db.LEDGER)) {
            adapter.preloadOutbox(c, preload, partitionCount, OPENING_BALANCE);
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
                        + "\",\"accountSeq\":" + v + ",\"type\":\"DEPOSIT\",\"amountCents\":100,\"resultingBalanceCents\":" + (OPENING_BALANCE + 100 * v)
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
