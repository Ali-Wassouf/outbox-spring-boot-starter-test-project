package space.aliwassouf.ledgerdemo.perf.adapter;

/**
 * Where a library's audit trail is (H1), and how to read it in the shape of DbSnapshot.Audit.
 *
 * @param table the audit table; its absence means the scenario ran without the trigger
 * @param query returns, in order: audit_id, event_id, op ('I', 'U' or 'D'), old_status, new_status
 *              (normalised like the outbox rows), attempts, owner, claim start (epoch us, 0 if none),
 *              next retry (epoch us, 0 if none), aggregate id, aggregate version, database time
 *              (epoch us) and txid; ordered by audit_id
 */
public record AuditSpec(String table, String query) {
}
