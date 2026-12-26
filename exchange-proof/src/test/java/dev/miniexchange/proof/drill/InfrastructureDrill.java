package dev.miniexchange.proof.drill;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** The two containers of compose.yaml. */
@Timeout(300)
class InfrastructureDrill {

    private static final int POSTGRES = 15432;
    private static final int KAFKA = 19092;

    /** Somebody can have started the containers by hand before this test. Then they must be there after it too. */
    @Test
    void should_leave_only_those_containers_that_ran_before() throws Exception {
        List<Integer> before = openPorts();

        try (Infrastructure first = new Infrastructure()) {
            assertThat(openPorts()).containsExactly(POSTGRES, KAFKA);
            try (Infrastructure second = new Infrastructure()) {
                assertThat(second.database()).isNotNull();
            }
            assertThat(openPorts()).as("after the end of a drill that found them running")
                    .containsExactly(POSTGRES, KAFKA);
        }

        assertThat(openPorts()).as("after the end of the drill that started them").isEqualTo(before);
    }

    private static List<Integer> openPorts() {
        return Stream.of(POSTGRES, KAFKA).filter(InfrastructureDrill::isOpen).toList();
    }

    private static boolean isOpen(int port) {
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress("127.0.0.1", port), 5_000);
            return true;
        } catch (IOException e) {
            return false;
        }
    }
}
