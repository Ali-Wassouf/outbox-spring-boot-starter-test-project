package space.aliwassouf.ledgerdemo.service.outbox;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class KafkaAccountEventHandlerTest {

    @Test
    void anInterruptWhileRunningIsTheHandlerTimeoutHoweverLittleTheHandlerRan() {
        // S7, 13 Dec: on a just-restarted replica the handler thread started late and ran under 95%
        // of the timeout; the relay's timeout had still fired, and the attempt counted.
        assertThat(KafkaAccountEventHandler.interruptPhase(false)).isEqualTo("HANDLER_TIMEOUT");
    }

    @Test
    void anInterruptWhileTheApplicationClosesIsTheShutdown() {
        assertThat(KafkaAccountEventHandler.interruptPhase(true)).isEqualTo("HANDLER_INTERRUPTED");
    }
}
