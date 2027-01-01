package space.aliwassouf.ledgerdemo.consumer;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

/**
 * Totals of the consumer's ordering state: applied, duplicate and gap deliveries (finding T3).
 * The real verification is perf-runner's InvariantChecker, which reads the tables directly.
 */
@RestController
@RequestMapping("/verification")
public class VerificationController {

    private final JdbcTemplate jdbc;

    public VerificationController(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @GetMapping("/summary")
    public Map<String, Object> summary() {
        return jdbc.queryForMap("select count(*) as accounts, coalesce(sum(applied), 0) as applied, "
                + "coalesce(sum(duplicates), 0) as duplicates, coalesce(sum(gaps), 0) as gaps, "
                + "coalesce(sum(gap_versions), 0) as gap_versions, "
                + "(select count(*) from received_event) as deliveries from account_state");
    }
}
