package dev.miniexchange.proof.drill;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.stream.Stream;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIf;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/** Drills P1 to P3 of section 6.3: a container dies or loses its data. In P1 and P2 the same service must go on. */
@Timeout(300)
@EnabledIf(value = "dev.miniexchange.proof.drill.DrillMode#isFull",
        disabledReason = "Only the full mode plays P1 to P3: -Ddrill.mode=full")
class InfrastructureDrill extends DrillSetup {

    static Stream<Long> seeds() {
        return DrillMode.seeds(0, 10);
    }

    @ParameterizedTest(name = "P1, seed {0}")
    @MethodSource("seeds")
    void should_lose_nothing_when_postgres_is_killed(long seed) throws Exception {
        assertGreen(play("P1", seed, round -> {
            ServiceProcess service = startWithMuchMoney(round);
            KillProofs proofs = new KillProofs(round, jdbc, seed);
            EngineProofs engines = new EngineProofs(round, service);
            PostgresProofs postgres = new PostgresProofs(round, jdbc);
            postgres.proveCommitsAreDurable();
            engines.awaitAllEngines();
            try {
                proofs.kill(service, () -> infrastructure.kill("postgres"));
                proofs.runUntil(service, Duration.ofSeconds(3));
                engines.awaitErrors();
                proofs.proveAway("PostgreSQL", Duration.ofSeconds(3));
            } finally {
                infrastructure.start("postgres");
            }
            proofs.awaitNextCommand();
            postgres.proveItHasStartedAgain();
            postgres.proveCommitsAreDurable();
            round.continueTraffic();
            proofs.proveOrdersWaited();
            round.proveAfterDraining(engines::proveEnginesWereBuiltAgain);
        }), "partitions with an error while PostgreSQL was away: ");
    }

    @ParameterizedTest(name = "P2, seed {0}")
    @MethodSource("seeds")
    void should_lose_nothing_when_kafka_is_killed(long seed) throws Exception {
        assertGreen(play("P2", seed, round -> {
            ServiceProcess service = startWithMuchMoney(round);
            KillProofs proofs = new KillProofs(round, jdbc, seed);
            try {
                proofs.kill(service, () -> infrastructure.kill("kafka"));
                proofs.awaitOrdersAfterTheKill();
                round.pauseTraffic();
                proofs.runUntil(service, Duration.ofSeconds(10));
                proofs.proveOrdersWereConfirmedAfterTheKill();
                proofs.proveAway("Kafka", Duration.ofSeconds(10));
            } finally {
                infrastructure.start("kafka");
            }
            proofs.awaitNextOrder();
            round.resumeTraffic();
            round.continueTraffic();
            round.proveAfterDraining(new EngineProofs(round, service)::tellShutOuts);
        }), "Kafka has shut out ");
    }

    @ParameterizedTest(name = "P3, seed {0}")
    @MethodSource("seeds")
    void should_lose_nothing_when_kafka_loses_its_data(long seed) throws Exception {
        assertGreen(play("P3", seed, round -> {
            ServiceProcess service = round.startService();
            round.startTraffic();
            KillProofs proofs = new KillProofs(round, jdbc, seed);
            proofs.kill(service, () -> {
                proofs.awaitSentOrders();
                service.kill();
                return service.toString();
            });
            proofs.findOrdersOnlyInKafka();
            infrastructure.loseKafkaData();
            proofs.proveKafkaIsEmpty();
            ServiceProcess next = round.startService();
            round.continueTraffic();
            round.awaitEnoughTraffic();
            round.proveAfterDraining(() -> proofs.proveOrdersWereSentAgain(next));
        }), "orders had their only message in the lost data, ");
    }

    /** With the usual money, most orders of a longer traffic would be refused. */
    private static ServiceProcess startWithMuchMoney(DrillRound round) throws Exception {
        ServiceProcess service = round.startService();
        round.deposit(MUCH_MORE);
        round.startTraffic();
        return service;
    }

    /** The report must also have the line that a drill writes after draining. */
    private static void assertGreen(DrillRound played, String lateLine) {
        assertThat(played.problems()).isEmpty();
        assertThat(played.folder().resolve("report.txt")).content().startsWith("GREEN").contains(lateLine);
    }
}
