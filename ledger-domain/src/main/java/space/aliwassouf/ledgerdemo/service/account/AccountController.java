package space.aliwassouf.ledgerdemo.service.account;

import org.springframework.dao.CannotAcquireLockException;
import org.springframework.dao.PessimisticLockingFailureException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;

/**
 * Every mutating response carries {@value #TX_HEADER}: the business transaction ids it committed,
 * so the load generator can follow each request to the consumer (findings T4, T9).
 */
@RestController
@RequestMapping("/accounts")
public class AccountController {

    public static final String TX_HEADER = "X-Transaction-Ids";

    private final AccountService accountService;

    public AccountController(AccountService accountService) {
        this.accountService = accountService;
    }

    @PostMapping
    public ResponseEntity<AccountResponse> create(@RequestBody CreateAccountRequest request) {
        Account account = accountService.createAccount(request.ownerName());
        return ResponseEntity.status(HttpStatus.CREATED).body(AccountResponse.from(account));
    }

    @GetMapping("/{id}")
    public AccountResponse get(@PathVariable UUID id) {
        return AccountResponse.from(accountService.getAccount(id));
    }

    @PostMapping("/{id}/deposit")
    public ResponseEntity<AccountResponse> deposit(@PathVariable UUID id, @RequestBody AmountRequest request) {
        AccountService.Result result = accountService.deposit(id, request.amountCents());
        return withTx(result.transactionIds(), AccountResponse.from(result.account()));
    }

    @PostMapping("/{id}/withdraw")
    public ResponseEntity<AccountResponse> withdraw(@PathVariable UUID id, @RequestBody AmountRequest request) {
        AccountService.Result result = accountService.withdraw(id, request.amountCents());
        return withTx(result.transactionIds(), AccountResponse.from(result.account()));
    }

    @PostMapping("/transfer")
    public ResponseEntity<Void> transfer(@RequestBody TransferRequest request) {
        List<UUID> ids = accountService.transfer(request.fromAccountId(), request.toAccountId(), request.amountCents());
        return ResponseEntity.noContent().header(TX_HEADER, join(ids)).build();
    }

    static <T> ResponseEntity<T> withTx(List<UUID> ids, T body) {
        return ResponseEntity.ok().header(TX_HEADER, join(ids)).body(body);
    }

    static String join(List<UUID> ids) {
        return ids.stream().map(UUID::toString).collect(Collectors.joining(","));
    }

    @ExceptionHandler(AccountNotFoundException.class)
    public ResponseEntity<ErrorResponse> handleNotFound(AccountNotFoundException ex) {
        return ResponseEntity.status(HttpStatus.NOT_FOUND).body(new ErrorResponse(ex.getMessage()));
    }

    @ExceptionHandler(InsufficientFundsException.class)
    public ResponseEntity<ErrorResponse> handleInsufficientFunds(InsufficientFundsException ex) {
        return ResponseEntity.status(HttpStatus.CONFLICT).body(new ErrorResponse(ex.getMessage()));
    }

    /** A database deadlock or lock timeout: the transaction rolled back cleanly (C9). */
    @ExceptionHandler({PessimisticLockingFailureException.class, CannotAcquireLockException.class})
    public ResponseEntity<ErrorResponse> handleLockFailure(RuntimeException ex) {
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).header("X-Lock-Failure", "true")
                .body(new ErrorResponse(ex.getClass().getSimpleName()));
    }

    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<ErrorResponse> handleBadRequest(IllegalArgumentException ex) {
        return ResponseEntity.status(HttpStatus.BAD_REQUEST).body(new ErrorResponse(ex.getMessage()));
    }

    public record CreateAccountRequest(String ownerName) {
    }

    public record AmountRequest(long amountCents) {
    }

    public record TransferRequest(UUID fromAccountId, UUID toAccountId, long amountCents) {
    }

    public record ErrorResponse(String message) {
    }

    public record AccountResponse(UUID id, String ownerName, long balanceCents, Instant createdAt, Instant updatedAt) {
        static AccountResponse from(Account account) {
            return new AccountResponse(account.getId(), account.getOwnerName(), account.getBalanceCents(),
                    account.getCreatedAt(), account.getUpdatedAt());
        }
    }
}
