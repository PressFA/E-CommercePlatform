package by.pressf.paymentms.it.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.core.io.ClassPathResource;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.client.RestClient;
import tools.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;

import static org.awaitility.Awaitility.await;

@TestConfiguration
public class DebeziumTestConfig {
    private record ConnectorPayload(String name, Map<String, Object> config) { }

    @Bean
    ApplicationRunner debeziumConnectorInitializer(@Value("${test.debezium.url}") String debeziumUrl,
                                                   ObjectMapper objectMapper,
                                                   JdbcTemplate jdbcTemplate) {
        return args -> {
            String connectorJson = new ClassPathResource("debezium/outbox-connector.json")
                    .getContentAsString(StandardCharsets.UTF_8);
            ConnectorPayload payload = objectMapper.readValue(connectorJson, ConnectorPayload.class);
            String slotName = String.valueOf(payload.config().get("slot.name"));

            RestClient.create()
                    .put()
                    .uri(debeziumUrl + "/connectors/{name}/config", payload.name())
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(payload.config())
                    .retrieve()
                    .toBodilessEntity();

            await("Postgres replication slot active")
                    .atMost(Duration.ofSeconds(5))
                    .pollInterval(Duration.ofMillis(250))
                    .until(() -> Boolean.TRUE.equals(jdbcTemplate.queryForObject(
                            "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_replication_slots WHERE slot_name = ? AND active = true)",
                            Boolean.class,
                            slotName
                    )));
        };
    }
}
