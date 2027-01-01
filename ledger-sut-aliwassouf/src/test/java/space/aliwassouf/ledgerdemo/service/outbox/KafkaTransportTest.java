package space.aliwassouf.ledgerdemo.service.outbox;

import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.NetworkException;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.errors.TimeoutException;
import org.junit.jupiter.api.Test;

import java.util.concurrent.ExecutionException;

import static org.assertj.core.api.Assertions.assertThat;

class KafkaTransportTest {

    @Test
    void kafkaThatCantBeReachedIsTheDestinationsProblem() {
        // S26: what send() threw while Toxiproxy cut the link (metadata not available within max.block.ms)
        assertThat(KafkaTransport.kafkaUnreachable(new KafkaException("Send failed",
                new TimeoutException("Topic account-events not present in metadata after 1000 ms")))).isTrue();
        assertThat(KafkaTransport.kafkaUnreachable(new ExecutionException(new NetworkException("disconnected"))))
                .isTrue();
        assertThat(KafkaTransport.kafkaUnreachable(new java.util.concurrent.TimeoutException())).isTrue();
    }

    @Test
    void aProblemWithTheRecordIsTheEventsOwn() {
        assertThat(KafkaTransport.kafkaUnreachable(new ExecutionException(new RecordTooLargeException("too large"))))
                .isFalse();
        assertThat(KafkaTransport.kafkaUnreachable(new SerializationException("bad"))).isFalse();
        assertThat(KafkaTransport.kafkaUnreachable(new IllegalStateException("bug"))).isFalse();
    }
}
