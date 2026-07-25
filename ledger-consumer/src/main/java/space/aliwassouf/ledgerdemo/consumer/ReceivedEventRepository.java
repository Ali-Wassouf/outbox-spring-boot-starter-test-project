package space.aliwassouf.ledgerdemo.consumer;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;

import java.util.List;
import java.util.UUID;

public interface ReceivedEventRepository extends JpaRepository<ReceivedEvent, UUID> {

    List<ReceivedEvent> findByAccountIdOrderByArrivalSeqAsc(UUID accountId);

    @Query("select distinct r.accountId from ReceivedEvent r")
    List<UUID> findDistinctAccountIds();
}