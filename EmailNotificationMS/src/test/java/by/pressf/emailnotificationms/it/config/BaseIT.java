package by.pressf.emailnotificationms.it.config;

import by.pressf.emailnotificationms.dao.repository.EventRepository;
import by.pressf.emailnotificationms.it.config.util.KafkaCollector;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.core.env.Environment;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;
import tools.jackson.databind.ObjectMapper;

import java.util.UUID;
import java.util.concurrent.TimeUnit;

@SpringBootTest
@ActiveProfiles("test")
@Import(ProducerAndConsumerTestConfig.class)
public abstract class BaseIT {
    private static final KafkaContainer KAFKA =
            new KafkaContainer(DockerImageName.parse("apache/kafka-native:4.3.0"));

    private static final PostgreSQLContainer POSTGRES =
            new PostgreSQLContainer(DockerImageName.parse("postgres:18-alpine"))
                    .withDatabaseName("ecommerce_db")
                    .withUsername("postgres")
                    .withPassword("postgres")
                    .withCopyFileToContainer(
                            MountableFile.forClasspathResource("db/init.sql"),
                            "/docker-entrypoint-initdb.d/init.sql"
                    );

    static {
        Startables.deepStart(KAFKA, POSTGRES).join();
    }

    @DynamicPropertySource
    private static void overrideProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);

        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
    }

    // ================================================
    // COMMON
    // ================================================

    @Autowired protected Environment env;
    @Autowired protected ObjectMapper mapper;
    @Autowired protected EventRepository eventRepository;
    @Autowired protected KafkaCollector kafkaCollector;
    @MockitoBean protected JavaMailSender mailSender;
    @Autowired private KafkaTemplate<String, Object> externalProducer;

    protected void sendMessage(String topic, String key, Object value, UUID messageId) {
        ProducerRecord<String, Object> record = new ProducerRecord<>(topic, key, value);
        record.headers().add("message_id", messageId.toString().getBytes());

        externalProducer.send(record).orTimeout(3, TimeUnit.SECONDS).join();
    }
}
