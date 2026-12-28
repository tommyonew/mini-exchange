package dev.miniexchange.proof.drill;

import static org.assertj.core.api.Assertions.assertThat;

import dev.miniexchange.api.OrderSide;
import dev.miniexchange.api.PlaceOrderRequest;
import dev.miniexchange.proof.drill.ClientJournal.Place;
import dev.miniexchange.proof.drill.ClientJournal.Refused;
import org.junit.jupiter.api.Test;

class OpenRequestsTest {

    private final ClientJournal journal = new ClientJournal();

    /**
     * In drill P4, a client whose reply still came sends its next request to a service that stands still already. That
     * request was not cut off.
     */
    @Test
    void should_count_only_the_requests_from_before_that_are_still_open() {
        int answered = journal.write(place("s1-c0-1"));
        journal.write(place("s1-c1-1"));
        OpenRequests before = new OpenRequests(journal);

        journal.write(answered, new Refused(422, "INSUFFICIENT_FUNDS"));
        journal.write(place("s1-c0-2"));

        assertThat(before.countStillOpen()).isEqualTo(1);
    }

    @Test
    void should_count_nothing_when_all_requests_from_before_have_their_reply() {
        int answered = journal.write(place("s1-c0-1"));
        OpenRequests before = new OpenRequests(journal);

        journal.write(answered, new Refused(422, "INSUFFICIENT_FUNDS"));
        journal.write(place("s1-c0-2"));

        assertThat(before.countStillOpen()).isZero();
    }

    private static Place place(String clientOrderId) {
        return new Place(new PlaceOrderRequest(3L, clientOrderId, "ALFA", OrderSide.BUY, 9100L, 100L));
    }
}
