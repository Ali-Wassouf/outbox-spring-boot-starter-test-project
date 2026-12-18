package space.aliwassouf.ledgerdemo.service.account;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import space.aliwassouf.ledgerdemo.perf.instrumentation.Trace;
import space.aliwassouf.outbox.core.publisher.OutboxEventPublisher;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

@Service
public class AccountService {

    public static final String AGGREGATE_TYPE = "Account";
    public static final String EVENT_TYPE_TRANSACTION_RECORDED = "AccountTransactionRecorded";
    public static final String BUSINESS_TX_ID_HEADER = "business_tx_id";

    private final AccountRepository accountRepository;
    private final AccountTransactionRepository transactionRepository;
    private final OutboxEventPublisher outboxEventPublisher;

    public AccountService(AccountRepository accountRepository, AccountTransactionRepository transactionRepository,
            OutboxEventPublisher outboxEventPublisher) {
        this.accountRepository = accountRepository;
        this.transactionRepository = transactionRepository;
        this.outboxEventPublisher = outboxEventPublisher;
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
        UUID tx = recordTransaction(account.getId(), TransactionType.DEPOSIT, amountCents, newBalance);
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
        UUID tx = recordTransaction(account.getId(), TransactionType.WITHDRAW, amountCents, newBalance);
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
        // This also means the outbox's per-aggregate counter lock (L5) is always taken under the
        // account's own row lock, so the L5 deadlock can't happen through this path (T15).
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

        UUID out = recordTransaction(fromAccount.getId(), TransactionType.TRANSFER_OUT, amountCents, fromNewBalance);
        UUID in = recordTransaction(toAccount.getId(), TransactionType.TRANSFER_IN, amountCents, toNewBalance);
        return List.of(out, in);
    }

    /**
     * Perf-only (L5 test, finding T15): publishes one balance-neutral event per account, in the
     * order given, in one transaction, without taking the account row locks. Two calls with the
     * same accounts in opposite orders contend only on the outbox's per-aggregate counter rows.
     */
    @Transactional
    public List<UUID> multiPublish(List<UUID> accountIds) {
        List<UUID> ids = new ArrayList<>();
        for (UUID accountId : accountIds) {
            Account account = accountRepository.findById(accountId)
                    .orElseThrow(() -> new AccountNotFoundException(accountId));
            ids.add(recordTransaction(account.getId(), TransactionType.NOOP, 0, account.getBalanceCents()));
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

    private UUID recordTransaction(UUID accountId, TransactionType type, long amountCents, long resultingBalanceCents) {
        AccountTransaction transaction = new AccountTransaction(
                UUID.randomUUID(), accountId, type, amountCents, resultingBalanceCents, Instant.now());
        transactionRepository.save(transaction);
        publishTransactionRecorded(transaction);
        return transaction.getId();
    }

    private void publishTransactionRecorded(AccountTransaction transaction) {
        AccountTransactionRecordedPayload payload = new AccountTransactionRecordedPayload(
                transaction.getId(), transaction.getAccountId(), transaction.getType(), transaction.getAmountCents(),
                transaction.getResultingBalanceCents(), transaction.getCreatedAt());
        String accountId = transaction.getAccountId().toString();
        outboxEventPublisher.publish(AGGREGATE_TYPE, accountId, EVENT_TYPE_TRANSACTION_RECORDED, payload,
                Map.of(BUSINESS_TX_ID_HEADER, transaction.getId().toString()));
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
