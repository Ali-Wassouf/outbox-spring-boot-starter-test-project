package space.aliwassouf.ledgerdemo.service.account;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import space.aliwassouf.outbox.core.publisher.OutboxEventPublisher;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

@Service
public class AccountService {

    private static final String AGGREGATE_TYPE = "Account";
    private static final String EVENT_TYPE_TRANSACTION_RECORDED = "AccountTransactionRecorded";

    private final AccountRepository accountRepository;
    private final AccountTransactionRepository transactionRepository;
    private final OutboxEventPublisher outboxEventPublisher;

    public AccountService(AccountRepository accountRepository, AccountTransactionRepository transactionRepository,
            OutboxEventPublisher outboxEventPublisher) {
        this.accountRepository = accountRepository;
        this.transactionRepository = transactionRepository;
        this.outboxEventPublisher = outboxEventPublisher;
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
    public Account deposit(UUID accountId, long amountCents) {
        requirePositive(amountCents);
        Account account = lockAccount(accountId);
        long newBalance = account.getBalanceCents() + amountCents;
        applyBalanceChange(account, newBalance);
        recordTransaction(account, TransactionType.DEPOSIT, amountCents, newBalance);
        return account;
    }

    @Transactional
    public Account withdraw(UUID accountId, long amountCents) {
        requirePositive(amountCents);
        Account account = lockAccount(accountId);
        long newBalance = account.getBalanceCents() - amountCents;
        if (newBalance < 0) {
            throw new InsufficientFundsException(accountId, amountCents, account.getBalanceCents());
        }
        applyBalanceChange(account, newBalance);
        recordTransaction(account, TransactionType.WITHDRAW, amountCents, newBalance);
        return account;
    }

    @Transactional
    public void transfer(UUID fromAccountId, UUID toAccountId, long amountCents) {
        requirePositive(amountCents);
        if (fromAccountId.equals(toAccountId)) {
            throw new IllegalArgumentException("Cannot transfer to the same account: " + fromAccountId);
        }

        // Lock both accounts in a fixed order (by id) regardless of transfer direction, so two
        // concurrent transfers between the same pair of accounts can never deadlock on row locks.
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

        recordTransaction(fromAccount, TransactionType.TRANSFER_OUT, amountCents, fromNewBalance);
        recordTransaction(toAccount, TransactionType.TRANSFER_IN, amountCents, toNewBalance);
    }

    private Account lockAccount(UUID accountId) {
        return accountRepository.findByIdForUpdate(accountId)
                .orElseThrow(() -> new AccountNotFoundException(accountId));
    }

    private void applyBalanceChange(Account account, long newBalanceCents) {
        account.setBalanceCents(newBalanceCents);
        account.setUpdatedAt(Instant.now());
    }

    private void recordTransaction(Account account, TransactionType type, long amountCents, long resultingBalanceCents) {
        AccountTransaction transaction = new AccountTransaction(
                UUID.randomUUID(), account.getId(), type, amountCents, resultingBalanceCents, Instant.now());
        transactionRepository.save(transaction);
        publishTransactionRecorded(transaction);
    }

    private void publishTransactionRecorded(AccountTransaction transaction) {
        AccountTransactionRecordedPayload payload = new AccountTransactionRecordedPayload(
                transaction.getAccountId(), transaction.getType(), transaction.getAmountCents(),
                transaction.getResultingBalanceCents(), transaction.getCreatedAt());
        outboxEventPublisher.publish(AGGREGATE_TYPE, transaction.getAccountId().toString(),
                EVENT_TYPE_TRANSACTION_RECORDED, payload, Map.of());
    }

    private void requirePositive(long amountCents) {
        if (amountCents <= 0) {
            throw new IllegalArgumentException("amountCents must be positive, got: " + amountCents);
        }
    }
}