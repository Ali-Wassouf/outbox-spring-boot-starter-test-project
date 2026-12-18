package space.aliwassouf.ledgerdemo.perf.cluster;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class ComposeClusterTest {

    @Test
    void aScaleDownRemovesTheHighestNumberedReplicasLikeCompose() {
        List<ComposeCluster.Replica> running = List.of(
                new ComposeCluster.Replica("a", "perflab-ledger-service-2", 18081),
                new ComposeCluster.Replica("b", "perflab-ledger-service-10", 18082),
                new ComposeCluster.Replica("c", "perflab-ledger-service-1", 18080),
                new ComposeCluster.Replica("d", "perflab-ledger-service-3", 18083));

        assertThat(ComposeCluster.scaleDownVictims(running, 2))
                .extracting(ComposeCluster.Replica::containerId).containsExactly("b", "d");
        assertThat(ComposeCluster.scaleDownVictims(running, 4)).isEmpty();
    }

    @Test
    void upLeavesOutTheReplicaScaleWhenItStartsOnlyOtherServices() {
        List<String> scale = List.of("--scale", "ledger-service=0");
        assertThat(ComposeCluster.upArgs(scale, "postgres", "kafka", "kafka-init"))
                .containsExactly("up", "-d", "postgres", "kafka", "kafka-init");
        assertThat(ComposeCluster.upArgs(scale)).containsExactly("up", "-d", "--scale", "ledger-service=0");
        assertThat(ComposeCluster.upArgs(scale, "ledger-service", "nginx"))
                .containsExactly("up", "-d", "--scale", "ledger-service=0", "ledger-service", "nginx");
    }
}
