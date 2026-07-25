package space.aliwassouf.ledgerdemo.consumer;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/verification")
public class VerificationController {

    private final ReceivedEventRepository repository;

    public VerificationController(ReceivedEventRepository repository) {
        this.repository = repository;
    }

    @GetMapping("/summary")
    public VerificationSummary summary() {
        List<UUID> accountIds = repository.findDistinctAccountIds();
        List<AccountOrderingResult> perAccount = accountIds.stream()
                .map(this::checkOrdering)
                .toList();
        long accountsOutOfOrder = perAccount.stream().filter(result -> !result.inOrder()).count();

        return new VerificationSummary(repository.count(), accountIds.size(), accountsOutOfOrder, perAccount);
    }

    private AccountOrderingResult checkOrdering(UUID accountId) {
        List<ReceivedEvent> events = repository.findByAccountIdOrderByArrivalSeqAsc(accountId);
        boolean inOrder = true;
        long previousSequenceNumber = Long.MIN_VALUE;
        for (ReceivedEvent event : events) {
            if (event.getSequenceNumber() <= previousSequenceNumber) {
                inOrder = false;
                break;
            }
            previousSequenceNumber = event.getSequenceNumber();
        }
        return new AccountOrderingResult(accountId, events.size(), inOrder);
    }

    public record AccountOrderingResult(UUID accountId, int eventCount, boolean inOrder) {
    }

    public record VerificationSummary(long totalReceived, long distinctAccounts, long accountsOutOfOrder,
            List<AccountOrderingResult> perAccount) {
    }
}