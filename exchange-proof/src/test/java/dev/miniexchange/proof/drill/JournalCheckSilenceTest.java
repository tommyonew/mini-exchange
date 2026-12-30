package dev.miniexchange.proof.drill;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.miniexchange.domain.order.OrderStatus;
import dev.miniexchange.proof.drill.ClientJournal.Place;
import dev.miniexchange.proof.drill.ClientJournal.Reply;
import dev.miniexchange.proof.drill.JournalCheck.Database;
import java.util.stream.Stream;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

/** What a correct service may do must never be reported. And no check gives an answer while it cannot know it. */
class JournalCheckSilenceTest extends JournalCheckSetup {

    @Nested
    class StaysSilent {

        @ParameterizedTest
        @EnumSource(names = "ACCEPTED", mode = EnumSource.Mode.EXCLUDE)
        void should_stay_silent_when_a_confirmed_order_is_stored(OrderStatus status) {
            sent(ORDER, stored(5, ORDER), stored(5, ORDER));
            isInDatabase(5, ORDER, status);

            assertThat(reported()).isEmpty();
        }

        @Test
        void should_stay_silent_when_a_refused_order_does_not_exist() {
            sent(ORDER, NOT_ENOUGH_MONEY, BACKLOG_FULL);

            assertThat(reported()).isEmpty();
        }

        /** 422 and 503 are not final. */
        @Test
        void should_stay_silent_when_an_order_was_accepted_after_refusals() {
            sent(ORDER, NOT_ENOUGH_MONEY, BACKLOG_FULL, stored(5, ORDER));
            isInDatabase(5, ORDER, OrderStatus.OPEN);

            assertThat(reported()).isEmpty();
        }

        @Test
        void should_stay_silent_when_the_repeat_after_a_missing_reply_was_confirmed() {
            sent(ORDER, NO_REPLY, stored(5, ORDER));
            isInDatabase(5, ORDER, OrderStatus.OPEN);

            assertThat(reported()).isEmpty();
        }

        /** The first request may have stored the order. The second one was refused because of its own terms. */
        @Test
        void should_stay_silent_when_an_id_was_refused_for_other_terms() {
            sent(ORDER, stored(5, ORDER));
            sent(OTHER_QUANTITY, ID_REUSED);
            isInDatabase(5, ORDER, OrderStatus.OPEN);

            assertThat(reported()).isEmpty();
        }

        @Test
        void should_stay_silent_when_two_accounts_use_the_same_client_order_id() {
            sent(ORDER, stored(5, ORDER));
            sent(OTHER_ACCOUNT, stored(6, OTHER_ACCOUNT));
            isInDatabase(5, ORDER, OrderStatus.OPEN);
            isInDatabase(6, OTHER_ACCOUNT, OrderStatus.OPEN);

            assertThat(reported()).isEmpty();
        }

        /** The order was filled before the engine saw the cancel. */
        @ParameterizedTest
        @EnumSource(names = {"CANCELLED", "FILLED"})
        void should_stay_silent_when_an_order_with_a_confirmed_cancel_is_final(OrderStatus status) {
            sent(ORDER, stored(5, ORDER));
            sentCancel(ORDER, 5, stored(5, ORDER));
            isInDatabase(5, ORDER, status);

            assertThat(reported()).isEmpty();
        }

        @Test
        void should_stay_silent_when_the_reply_to_a_cancel_is_missing_and_the_order_is_live() {
            sent(ORDER, stored(5, ORDER));
            sentCancel(ORDER, 5, NO_REPLY);
            isInDatabase(5, ORDER, OrderStatus.OPEN);

            assertThat(reported()).isEmpty();
        }

        /** The refusal is about the cancel. It says nothing about the order. */
        @Test
        void should_stay_silent_when_the_order_was_filled_before_the_cancel() {
            sent(ORDER, stored(5, ORDER));
            sentCancel(ORDER, 5, ALREADY_FILLED);
            isInDatabase(5, ORDER, OrderStatus.FILLED);

            assertThat(reported()).isEmpty();
        }

        static Stream<Reply> repliesToACancel() {
            return Stream.of(stored(5, ORDER), ALREADY_FILLED, BACKLOG_FULL, SERVER_ERROR, NO_REPLY);
        }

        /** The service may have stored the request before its reply went wrong or got lost. */
        @ParameterizedTest
        @MethodSource("repliesToACancel")
        void should_stay_silent_when_a_client_asked_for_the_cancel(Reply reply) {
            sent(ORDER, stored(5, ORDER));
            sentCancel(ORDER, 5, reply);
            isInDatabaseAfterACancelCommand(5, ORDER, OrderStatus.CANCELLED);

            assertThat(reported()).isEmpty();
        }

        /** The engine cancelled the order by itself, so there is no cancel command and no request. */
        @Test
        void should_stay_silent_when_rule_M6_cancelled_the_order() {
            sent(ORDER, stored(5, ORDER));
            isInDatabase(5, ORDER, OrderStatus.CANCELLED);

            assertThat(reported()).isEmpty();
        }

        /** C7 is only about cancelled orders. A cancel of a filled order changes nothing. */
        @Test
        void should_stay_silent_when_a_cancel_without_a_request_came_after_the_order_was_filled() {
            sent(ORDER, stored(5, ORDER));
            isInDatabaseAfterACancelCommand(5, ORDER, OrderStatus.FILLED);

            assertThat(reported()).isEmpty();
        }
    }

    /** C4 and C5 speak about the time after draining. The other five hold at any time without traffic. */
    @Nested
    class BeforeDraining {

        @Test
        void should_stay_silent_before_draining_when_the_engine_has_work_left() {
            sent(ORDER, stored(5, ORDER));
            sent(OTHER_ACCOUNT, stored(6, OTHER_ACCOUNT));
            sentCancel(OTHER_ACCOUNT, 6, stored(6, OTHER_ACCOUNT));
            isInDatabase(5, ORDER, OrderStatus.ACCEPTED);
            isInDatabase(6, OTHER_ACCOUNT, OrderStatus.OPEN);

            assertThat(reportedBeforeDraining()).isEmpty();
        }

        @Test
        void should_report_C1_and_C2_before_draining() {
            sent(ORDER, stored(5, ORDER), stored(6, ORDER));

            assertThat(reportedBeforeDraining()).containsExactly("C1", "C1", "C2");
        }

        @Test
        void should_report_C3_and_C6_before_draining() {
            sent(ORDER, NOT_ENOUGH_MONEY);
            isInDatabase(5, ORDER, OrderStatus.OPEN);
            isInDatabase(6, OTHER_ACCOUNT, OrderStatus.OPEN);

            assertThat(reportedBeforeDraining()).containsExactly("C3", "C6");
        }

        /** The command of the second order still waits. That is no reason to be silent about the first one. */
        @Test
        void should_report_C7_before_draining() {
            sent(ORDER, stored(5, ORDER));
            sent(OTHER_ACCOUNT, stored(6, OTHER_ACCOUNT));
            isInDatabaseAfterACancelCommand(5, ORDER, OrderStatus.CANCELLED);
            isInDatabase(6, OTHER_ACCOUNT, OrderStatus.ACCEPTED);

            assertThat(reportedBeforeDraining()).containsExactly("C7");
        }

        @Test
        void should_refuse_the_checks_after_draining_when_commands_are_pending() {
            JournalCheck check = new JournalCheck(journal, () -> new Database(1, database));

            assertThatThrownBy(check::checkAfterDraining).isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("pending commands: 1");
        }
    }

    /** With traffic, a correct order could look lost or unknown, because the journal and the database move apart. */
    @Nested
    class DuringTraffic {

        @Test
        void should_refuse_to_check_when_a_request_is_under_way() {
            journal.write(new Place(ORDER));
            JournalCheck check = new JournalCheck(journal, () -> new Database(0, database));

            assertThatThrownBy(check::checkBeforeDraining).isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("under way");
            assertThatThrownBy(check::checkAfterDraining).isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("under way");
        }

        /** The request came and went while the orders were read. So they may not contain it. */
        @Test
        void should_refuse_to_check_when_a_request_was_sent_while_the_orders_were_read() {
            JournalCheck check = new JournalCheck(journal, () -> {
                sent(ORDER, stored(5, ORDER));
                return new Database(0, database);
            });

            assertThatThrownBy(check::checkAfterDraining).isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("under way");
        }
    }
}
