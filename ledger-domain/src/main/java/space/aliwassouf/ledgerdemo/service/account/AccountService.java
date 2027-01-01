package space.aliwassouf.ledgerdemo.service.account;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import space.aliwassouf.ledgerdemo.perf.instrumentation.Trace;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

@Service
public class AccountService {

    public static final String AGGREGATE_TYPE = OutboxPort.AGGREGATE_TYPE;
    public static final String EVENT_TYPE_TRANSACTION_RECORDED = OutboxPort.EVENT_TYPE;
    public static final String BUSINESS_TX_ID_HEADER = "business_tx_id";

    private final AccountRepository accountRepository;
    private final AccountTransactionRepository transactionRepository;
    private final OutboxPort outbox;

    public AccountService(AccountRepository accountRepository, AccountTransactionRepository transactionRepository,
            OutboxPort outbox) {
        this.accountRepository = accountRepository;
        this.transactionRepository = transactionRepository;
        this.outbox = outbox;
    }

    /** The account after the operation and the business transaction ids it committed. */
    public record Result(Account account, List<UUID> transactionIds) {
    }

    @Transactional
    public Account createAccount(String ownerName) {
        Instant now = Instant.now();
        Account account = new Account(UUID.randomUUID(), ownerName, 0L, now, now);
        return accountRepository.save(account);
    }

    public Account getAccount(UUID accountId) {
        return accountRepository.findById(accountId)
                .orElseThrow(() -> new AccountNotFoundException(accountId));
    }

    @Transactional
    public Result deposit(UUID accountId, long amountCents) {
        requirePositive(amountCents);
        Account account = lockAccount(accountId);
        long newBalance = account.getBalanceCents() + amountCents;
        applyBalanceChange(account, newBalance);
        UUID tx = recordTransaction(account, TransactionType.DEPOSIT, amountCents, newBalance);
        return new Result(account, List.of(tx));
    }

    @Transactional
    public Result withdraw(UUID accountId, long amountCents) {
        requirePositive(amountCents);
        Account account = lockAccount(accountId);
        long newBalance = account.getBalanceCents() - amountCents;
        if (newBalance < 0) {
            throw new InsufficientFundsException(accountId, amountCents, account.getBalanceCents());
        }
        applyBalanceChange(account, newBalance);
        UUID tx = recordTransaction(account, TransactionType.WITHDRAW, amountCents, newBalance);
        return new Result(account, List.of(tx));
    }

    @Transactional
    public List<UUID> transfer(UUID fromAccountId, UUID toAccountId, long amountCents) {
        requirePositive(amountCents);
        if (fromAccountId.equals(toAccountId)) {
            throw new IllegalArgumentException("Cannot transfer to the same account: " + fromAccountId);
        }

        // Lock both accounts in a fixed order (by id) regardless of transfer direction, so two
        // concurrent transfers between the same pair of accounts can never deadlock on row locks.
        // This also means account_seq and the outbox's per-aggregate counter lock (L5) are always
        // taken under the account's own row lock, so the L5 deadlock can't happen through this path (T15).
        boolean fromFirst = fromAccountId.compareTo(toAccountId) < 0;
        UUID firstId = fromFirst ? fromAccountId : toAccountId;
        UUID secondId = fromFirst ? toAccountId : fromAccountId;
        Account first = lockAccount(firstId);
        Account second = lockAccount(secondId);
        Account fromAccount = fromFirst ? first : second;
        Account toAccount = fromFirst ? second : first;

        long fromNewBalance = fromAccount.getBalanceCents() - amountCents;
        if (fromNewBalance < 0) {
            throw new InsufficientFundsException(fromAccountId, amountCents, fromAccount.getBalanceCents());
        }
        long toNewBalance = toAccount.getBalanceCents() + amountCents;

        applyBalanceChange(fromAccount, fromNewBalance);
        applyBalanceChange(toAccount, toNewBalance);

        UUID out = recordTransaction(fromAccount, TransactionType.TRANSFER_OUT, amountCents, fromNewBalance);
        UUID in = recordTransaction(toAccount, TransactionType.TRANSFER_IN, amountCents, toNewBalance);
        return List.of(out, in);
    }

    /**
     * Perf-only (L5 test, finding T15): publishes one balance-neutral event per account, in the
     * order given, in one transaction. Each account's row is locked just before its event, for its
     * account_seq, so two calls with the same accounts in opposite orders form the same lock cycle
     * as before the message contract; it now closes on the account row instead of on a library's
     * per-aggregate counter, which the row lock always precedes.
     */
    @Transactional
    public List<UUID> multiPublish(List<UUID> accountIds) {
        List<UUID> ids = new ArrayList<>();
        for (UUID accountId : accountIds) {
            Account account = lockAccount(accountId);
            ids.add(recordTransaction(account, TransactionType.NOOP, 0, account.getBalanceCents()));
        }
        return ids;
    }

    private Account lockAccount(UUID accountId) {
        return accountRepository.findByIdForUpdate(accountId)
                .orElseThrow(() -> new AccountNotFoundException(accountId));
    }

    private void applyBalanceChange(Account account, long newBalanceCents) {
        account.setBalanceCents(newBalanceCents);
        account.setUpdatedAt(Instant.now());
    }

    /** {@code account} must be locked by this transaction: its event sequence is advanced here. */
    private UUID recordTransaction(Account account, TransactionType type, long amountCents, long resultingBalanceCents) {
        AccountTransaction transaction = new AccountTransaction(UUID.randomUUID(), account.getId(),
                account.nextEventSeq(), type, amountCents, resultingBalanceCents, Instant.now());
        transactionRepository.save(transaction);
        publishTransactionRecorded(transaction);
        return transaction.getId();
    }

    private void publishTransactionRecorded(AccountTransaction transaction) {
        AccountTransactionRecordedPayload payload = new AccountTransactionRecordedPayload(
                transaction.getId(), transaction.getAccountId(), transaction.getAccountSeq(), transaction.getType(),
                transaction.getAmountCents(), transaction.getResultingBalanceCents(), transaction.getCreatedAt());
        String accountId = transaction.getAccountId().toString();
        outbox.publish(payload);
        if (Trace.sampled(accountId) && TransactionSynchronizationManager.isSynchronizationActive()) {
            UUID btx = transaction.getId();
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    Trace.entry("PUBLISH_COMMITTED").agg(accountId).btx(btx).emit();
                }
            });
        }
    }

    private void requirePositive(long amountCents) {
        if (amountCents <= 0) {
            throw new IllegalArgumentException("amountCents must be positive, got: " + amountCents);
        }
    }
}
