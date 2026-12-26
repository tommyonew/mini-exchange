package dev.miniexchange.proof.drill;

import static org.assertj.core.api.Assertions.assertThat;

import dev.miniexchange.domain.order.OrderStatus;
import dev.miniexchange.proof.drill.JournalCheck.Database;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/** Each planted error is found by its own check. The cases that must stay silent are in JournalCheckSilenceTest. */
class JournalCheckTest extends JournalCheckSetup {

    @Test
    void should_report_C1_when_confirmed_order_is_missing() {
        sent(ORDER, stored(5, ORDER));

        assertThat(new JournalCheck(journal, () -> new Database(0, database)).checkAfterDraining()).singleElement()
                .satisfies(finding -> assertThat(finding.check()).isEqualTo("C1"))
                .satisfies(finding -> assertThat(finding.detail()).contains("a-1", "order 5"));
    }

    @Test
    void should_report_C1_when_only_the_repeat_was_confirmed_and_the_order_is_missing() {
        sent(ORDER, NO_REPLY, stored(5, ORDER));

        assertThat(reported()).containsExactly("C1");
    }

    /** It is one lost order and not three, although the engine changed it between the replies. */
    @Test
    void should_report_C1_once_when_a_missing_order_was_confirmed_three_times() {
        sent(ORDER, stored(5, ORDER, "ACCEPTED"), stored(5, ORDER, "OPEN"), stored(5, ORDER, "FILLED"));

        assertThat(reported()).containsExactly("C1");
    }

    /** The order that the client knows by its id is not there, and its own id leads to a second one. */
    @Test
    void should_report_C1_and_C2_when_the_confirmed_order_has_another_id() {
        sent(ORDER, stored(5, ORDER));
        isInDatabase(6, ORDER, OrderStatus.OPEN);

        assertThat(reported()).containsExactly("C1", "C2");
    }

    /** The client was told something wrong, and nobody sent the order that is stored. */
    @Test
    void should_report_C1_and_C3_when_the_confirmed_order_is_stored_with_other_terms() {
        sent(ORDER, stored(5, ORDER));
        isInDatabase(5, OTHER_QUANTITY, OrderStatus.OPEN);

        assertThat(reported()).containsExactly("C1", "C3");
    }

    @Test
    void should_report_C1_when_the_reply_shows_other_terms_than_the_request() {
        sent(ORDER, stored(5, OTHER_QUANTITY));
        isInDatabase(5, ORDER, OrderStatus.OPEN);

        assertThat(reported()).containsExactly("C1");
    }

    @Test
    void should_report_C2_when_two_replies_carry_different_order_ids() {
        sent(ORDER, stored(5, ORDER), stored(6, ORDER));
        isInDatabase(5, ORDER, OrderStatus.OPEN);
        isInDatabase(6, ORDER, OrderStatus.OPEN);

        assertThat(reported()).containsExactly("C2");
    }

    @Test
    void should_report_C2_when_the_reply_to_the_cancel_carries_another_order_id() {
        sent(ORDER, stored(5, ORDER));
        sentCancel(ORDER, 5, stored(6, ORDER));
        isInDatabase(5, ORDER, OrderStatus.CANCELLED);

        assertThat(reported()).containsExactly("C2");
    }

    /** Nobody was told about the second copy, but the order is doubled all the same. */
    @Test
    void should_report_C2_when_an_order_is_stored_twice() {
        sent(ORDER, stored(5, ORDER));
        isInDatabase(5, ORDER, OrderStatus.OPEN);
        isInDatabase(6, ORDER, OrderStatus.OPEN);

        assertThat(reported()).containsExactly("C2");
    }

    @Test
    void should_report_C3_when_the_client_did_not_send_the_order() {
        isInDatabase(5, ORDER, OrderStatus.OPEN);

        assertThat(reported()).containsExactly("C3");
    }

    @Test
    void should_report_C3_when_the_order_belongs_to_another_account() {
        sent(ORDER, NO_REPLY);
        isInDatabase(5, OTHER_ACCOUNT, OrderStatus.OPEN);

        assertThat(reported()).containsExactly("C3");
    }

    /** No reply told the client what is stored. So only C3 can see this. */
    @Test
    void should_report_C3_when_an_order_without_a_reply_is_stored_with_other_terms() {
        sent(ORDER, NO_REPLY);
        isInDatabase(5, OTHER_QUANTITY, OrderStatus.OPEN);

        assertThat(reported()).containsExactly("C3");
    }

    @ParameterizedTest
    @EnumSource(names = {"OPEN", "PARTIALLY_FILLED"})
    void should_report_C4_when_an_order_with_a_confirmed_cancel_is_live(OrderStatus status) {
        sent(ORDER, stored(5, ORDER));
        sentCancel(ORDER, 5, stored(5, ORDER));
        isInDatabase(5, ORDER, status);

        assertThat(reported()).containsExactly("C4");
    }

    @Test
    void should_report_C1_and_C4_when_an_order_with_a_confirmed_cancel_is_missing() {
        sent(ORDER, stored(5, ORDER));
        sentCancel(ORDER, 5, stored(5, ORDER));

        assertThat(reported()).containsExactly("C1", "C4");
    }

    @Test
    void should_report_C5_when_an_order_still_waits_after_draining() {
        sent(ORDER, stored(5, ORDER));
        isInDatabase(5, ORDER, OrderStatus.ACCEPTED);

        assertThat(reported()).containsExactly("C5");
    }

    /** The client does not know this order, but it was accepted. So it is lost all the same. */
    @Test
    void should_report_C5_when_an_order_without_a_reply_still_waits_after_draining() {
        sent(ORDER, NO_REPLY);
        isInDatabase(5, ORDER, OrderStatus.ACCEPTED);

        assertThat(reported()).containsExactly("C5");
    }

    @Test
    void should_report_C6_when_an_order_with_only_refusals_exists() {
        sent(ORDER, NOT_ENOUGH_MONEY, BACKLOG_FULL);
        isInDatabase(5, ORDER, OrderStatus.OPEN);

        assertThat(reported()).containsExactly("C6");
    }

    /** The other terms were refused, so the missing reply to the first ones is no excuse for them. */
    @Test
    void should_report_C6_when_an_id_is_stored_with_the_terms_that_were_refused() {
        sent(ORDER, NO_REPLY);
        sent(OTHER_QUANTITY, ID_REUSED);
        isInDatabase(5, OTHER_QUANTITY, OrderStatus.OPEN);

        assertThat(reported()).containsExactly("C6");
    }

    @Test
    void should_report_C7_when_an_order_is_cancelled_without_a_request() {
        sent(ORDER, stored(5, ORDER));
        isInDatabaseAfterACancelCommand(5, ORDER, OrderStatus.CANCELLED);

        assertThat(new JournalCheck(journal, () -> new Database(0, database)).checkAfterDraining()).singleElement()
                .satisfies(finding -> assertThat(finding.check()).isEqualTo("C7"))
                .satisfies(finding -> assertThat(finding.detail()).contains("a-1", "orderId=5,"));
    }

    /** The same account has cancelled its second order, and the two ids look alike. */
    @Test
    void should_report_C7_when_the_client_cancelled_another_order() {
        sent(ORDER, stored(5, ORDER));
        sent(SECOND_ORDER, stored(50, SECOND_ORDER));
        sentCancel(SECOND_ORDER, 50, stored(50, SECOND_ORDER));
        isInDatabaseAfterACancelCommand(5, ORDER, OrderStatus.CANCELLED);
        isInDatabaseAfterACancelCommand(50, SECOND_ORDER, OrderStatus.CANCELLED);

        assertThat(new JournalCheck(journal, () -> new Database(0, database)).checkAfterDraining()).singleElement()
                .satisfies(finding -> assertThat(finding.check()).isEqualTo("C7"))
                .satisfies(finding -> assertThat(finding.detail()).contains("orderId=5,"));
    }

    /** The service gets only the order id. So the terms next to it in the journal are no request for this order. */
    @Test
    void should_report_C7_when_the_cancel_request_carried_another_order_id() {
        sent(ORDER, NO_REPLY);
        sentCancel(ORDER, 50, NO_REPLY);
        isInDatabaseAfterACancelCommand(5, ORDER, OrderStatus.CANCELLED);

        assertThat(reported()).containsExactly("C7");
    }

    /** The lost reply can hide a 201. So the order may exist, and it may be missing. */
    @Test
    void should_draw_no_conclusion_when_one_reply_is_missing() {
        sent(ORDER, NOT_ENOUGH_MONEY, NO_REPLY, NOT_ENOUGH_MONEY);

        assertThat(reported()).isEmpty();

        isInDatabase(5, ORDER, OrderStatus.OPEN);

        assertThat(reported()).isEmpty();
    }
}
