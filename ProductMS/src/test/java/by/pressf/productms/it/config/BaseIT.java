package by.pressf.productms.it.config;

import by.pressf.productms.dao.repository.EventRepository;
import by.pressf.productms.dao.repository.ProductHistoryRepository;
import by.pressf.productms.dao.repository.ProductRepository;
import by.pressf.productms.it.config.util.KafkaCollector;
import io.debezium.testing.testcontainers.DebeziumContainer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Import;
import org.springframework.core.env.Environment;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.test.web.servlet.MockMvc;
import org.testcontainers.containers.Network;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;
import tools.jackson.databind.ObjectMapper;

import java.util.UUID;
import java.util.concurrent.TimeUnit;

@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("test")
@Import({ProducerAndConsumerTestConfig.class, DebeziumTestConfig.class})
public abstract class BaseIT {
    private static final Network network = Network.newNetwork();

    private static final KafkaContainer KAFKA =
            new KafkaContainer(DockerImageName.parse("apache/kafka-native:4.3.0"))
                    .withNetwork(network)
                    .withListener("kafka:19092");

    private static final PostgreSQLContainer POSTGRES =
            new PostgreSQLContainer(DockerImageName.parse("postgres:18-alpine"))
                    .withDatabaseName("ecommerce_db")
                    .withUsername("postgres")
                    .withPassword("postgres")
                    .withCopyFileToContainer(
                            MountableFile.forClasspathResource("db/init.sql"),
                            "/docker-entrypoint-initdb.d/init.sql"
                    )
                    .withNetwork(network)
                    .withNetworkAliases("postgres")
                    .withCommand("postgres", "-c", "wal_level=logical");

    private static final DebeziumContainer DEBEZIUM =
            new DebeziumContainer(DockerImageName.parse("quay.io/debezium/connect:3.8.0.Final"))
                    .withNetwork(network)
                    .withEnv("BOOTSTRAP_SERVERS", "kafka:19092")
                    .dependsOn(KAFKA, POSTGRES);

    static {
        Startables.deepStart(KAFKA, POSTGRES, DEBEZIUM).join();
    }

    @DynamicPropertySource
    private static void overrideProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);

        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);

        registry.add("test.debezium.url", DEBEZIUM::getTarget);
    }

    // ================================================
    // COMMON
    // ================================================

    @Autowired protected ObjectMapper mapper;
    @MockitoSpyBean protected ProductRepository productRepository;

    // ================================================
    // ProductRestControllerIT
    // ================================================

    @Autowired protected MockMvc mockMvc;

    // ================================================
    // ProductCommandsIT
    // ================================================

    @Autowired protected Environment env;
    @Autowired protected EventRepository eventRepository;
    @Autowired protected ProductHistoryRepository productHistoryRepository;
    @Autowired protected KafkaCollector kafkaCollector;
    @Autowired private KafkaTemplate<String, Object> externalProducer;

    protected void sendMessage(String topic, String key, Object value, UUID messageId) {
        ProducerRecord<String, Object> record = new ProducerRecord<>(topic, key, value);
        record.headers().add("message_id", messageId.toString().getBytes());

        externalProducer.send(record).orTimeout(3, TimeUnit.SECONDS).join();
    }
}
