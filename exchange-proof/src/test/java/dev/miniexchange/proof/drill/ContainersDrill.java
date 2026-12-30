package dev.miniexchange.proof.drill;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.jdbc.core.JdbcTemplate;

/** The two containers of compose.yaml. */
@Timeout(300)
class ContainersDrill {

    private static final int POSTGRES = 15432;
    private static final int KAFKA = 19092;
    private static final Map<String, Object> KAFKA_ADDRESS = Map.of("bootstrap.servers", "127.0.0.1:" + KAFKA);

    private List<Integer> openBefore;
    private Infrastructure infrastructure;
    private JdbcTemplate jdbc;

    @BeforeEach
    void start() throws Exception {
        openBefore = openPorts();
        infrastructure = new Infrastructure();
        jdbc = new JdbcTemplate(infrastructure.database());
    }

    @AfterEach
    void stop() throws Exception {
        if (infrastructure != null) {
            infrastructure.close();
        }
    }

    /** Somebody can have started the containers by hand before this test. Then they must be there after it too. */
    @Test
    void should_leave_only_those_containers_that_ran_before() throws Exception {
        assertThat(openPorts()).containsExactly(POSTGRES, KAFKA);

        new Infrastructure().close();
        assertThat(openPorts()).as("after a drill that found them running").containsExactly(POSTGRES, KAFKA);

        infrastructure.close();
        assertThat(openPorts()).as("after the drill that started them").isEqualTo(openBefore);
    }

    /** Rule 12. Without these settings, a kill of PostgreSQL would prove nothing. */
    @Test
    void should_write_every_commit_to_the_disk() {
        assertThat(jdbc.queryForObject("SHOW fsync", String.class)).isEqualTo("on");
        assertThat(jdbc.queryForObject("SHOW synchronous_commit", String.class)).isEqualTo("on");
        assertThat(jdbc.queryForObject("SHOW full_page_writes", String.class)).isEqualTo("on");
    }

    /** A broker that makes a missing topic by itself gives it one partition, not four. */
    @Test
    void should_not_let_the_broker_make_a_topic() throws Exception {
        ConfigResource broker = new ConfigResource(ConfigResource.Type.BROKER, "1");
        try (Admin admin = Admin.create(KAFKA_ADDRESS)) {
            assertThat(admin.describeConfigs(List.of(broker)).all().get().get(broker)
                    .get("auto.create.topics.enable").value()).isEqualTo("false");
        }
    }

    /** The first call finds a new broker without the topic, the second one finds two messages in two partitions. */
    @Test
    void should_have_no_table_and_no_message_when_cleared() throws Exception {
        infrastructure.clear();
        try (Admin admin = Admin.create(KAFKA_ADDRESS); KafkaProducer<String, String> producer =
                new KafkaProducer<>(KAFKA_ADDRESS, new StringSerializer(), new StringSerializer())) {
            if (!admin.listTopics().names().get().contains("order-command")) {
                admin.createTopics(List.of(new NewTopic("order-command", 4, (short) 1))).all().get();
            }
            jdbc.execute("CREATE TABLE orders (id BIGINT GENERATED ALWAYS AS IDENTITY)");
            producer.send(new ProducerRecord<>("order-command", 0, "ALFA", "old")).get();
            producer.send(new ProducerRecord<>("order-command", 3, "KAPA", "old")).get();
            assertThat(List.of(messages(admin, 0), messages(admin, 3))).containsExactly(1L, 1L);

            infrastructure.clear();

            assertThat(jdbc.queryForList("SELECT relname FROM pg_class WHERE relnamespace = 'public'::regnamespace",
                    String.class)).isEmpty();
            assertThat(List.of(messages(admin, 0), messages(admin, 3))).containsExactly(0L, 0L);
        }
    }

    /** Drill P1. The kill is no clean stop, and what was committed before it is still there. */
    @Test
    void should_keep_every_commit_when_postgres_is_killed_and_started_again() throws Exception {
        infrastructure.clear();
        jdbc.execute("CREATE TABLE kept (id BIGINT)");
        jdbc.execute("INSERT INTO kept VALUES (7)");

        assertThat(infrastructure.kill("postgres")).isEqualTo("exited, exit code 137");
        assertThat(openPorts()).containsExactly(KAFKA);
        infrastructure.start("postgres");

        assertThat(jdbc.queryForList("SELECT id FROM kept", Long.class)).containsExactly(7L);
    }

    /** Drill P3. Somebody else can have started the container, so it is not removed. */
    @Test
    void should_have_the_same_container_without_a_topic_when_kafka_has_lost_its_data() throws Exception {
        List<String> containers = containers();
        try (Admin admin = Admin.create(KAFKA_ADDRESS)) {
            if (admin.listTopics().names().get().isEmpty()) {
                admin.createTopics(List.of(new NewTopic("order-command", 4, (short) 1))).all().get();
            }

            infrastructure.loseKafkaData();

            assertThat(admin.listTopics().names().get()).isEmpty();
        }
        assertThat(containers()).hasSize(2).isEqualTo(containers);
    }

    private static List<String> containers() throws Exception {
        Process list = new ProcessBuilder("docker", "ps", "--all", "--quiet", "--filter",
                "label=com.docker.compose.project=mini-exchange").start();
        return list.inputReader().lines().toList();
    }

    /** Docker starts no command in a container that is paused. */
    @Test
    void should_save_the_tables_when_the_database_stands_still_for_a_while() throws Exception {
        Process pause = new ProcessBuilder("sh", "-c", """
                docker pause $(docker ps --quiet --filter publish=15432) && echo paused && sleep 3
                docker unpause $(docker ps --quiet --filter publish=15432)
                """).start();
        assertThat(pause.inputReader().lines().anyMatch("paused"::equals)).isTrue();

        assertThatCode(() -> infrastructure.dumpTables()).doesNotThrowAnyException();
    }

    private static long messages(Admin admin, int partition) throws Exception {
        return offset(admin, partition, OffsetSpec.latest()) - offset(admin, partition, OffsetSpec.earliest());
    }

    private static long offset(Admin admin, int partition, OffsetSpec which) throws Exception {
        TopicPartition place = new TopicPartition("order-command", partition);
        return admin.listOffsets(Map.of(place, which)).partitionResult(place).get().offset();
    }

    private static List<Integer> openPorts() {
        return Stream.of(POSTGRES, KAFKA).filter(ContainersDrill::isOpen).toList();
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
