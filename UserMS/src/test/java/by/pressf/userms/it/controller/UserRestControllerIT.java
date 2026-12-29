package by.pressf.userms.it.controller;

import by.pressf.core.dto.choreography.events.UserBalanceCreditedEvent;
import by.pressf.userms.dao.entity.UserEntity;
import by.pressf.userms.dto.incoming.CreateUserRequest;
import by.pressf.userms.dto.incoming.TopUpBalanceRequest;
import by.pressf.userms.it.config.BaseIT;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MvcResult;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Objects;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.reset;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.patch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

public class UserRestControllerIT extends BaseIT {
    @BeforeEach
    void setUp() {
        reset(userRepository);
        kafkaCollector.clear();
        userRepository.deleteAll();
    }

    @Test
    void should_CreateUser_When_CreateUserRequestIsValid() throws Exception {
        // Arrange
        CreateUserRequest request = new CreateUserRequest(
                "test@mail.com",
                "12345678",
                "Danny_Black"
        );

        // Act
        MvcResult result = mockMvc.perform(post("/api/v1/user")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(mapper.writeValueAsString(request)))
                .andExpectAll(
                        status().isCreated(),
                        content().contentType(MediaType.APPLICATION_JSON),
                        jsonPath("$.userId").exists()
                )
                .andReturn();

        // Assert
        String jsonResponse = result.getResponse().getContentAsString();
        String userIdStr = mapper.readTree(jsonResponse).get("userId").asString();
        UUID userId = UUID.fromString(userIdStr);

        UserEntity savedUser = userRepository.findById(userId)
                .orElseThrow(() -> new AssertionError("Пользователь не был сохранен в БД"));

        assertThat(savedUser.getId().version()).isEqualTo(7);
        assertThat(savedUser.getUsername()).isEqualTo("test@mail.com");
        assertThat(savedUser.getPassword()).isEqualTo("12345678");
        assertThat(savedUser.getName()).isEqualTo("Danny_Black");
        assertThat(savedUser.getBalance()).isEqualByComparingTo(BigDecimal.ZERO);
        assertThat(savedUser.getVersion()).isEqualTo(0);
    }

    @Test
    void should_ReturnConflict_When_UsernameAlreadyExists() throws Exception {
        // Arrange
        userRepository.save(UserEntity.builder()
                .username("test@mail.com")
                .password("12345")
                .name("Danny")
                .balance(new BigDecimal("100.00"))
                .build());

        CreateUserRequest duplicateRequest = new CreateUserRequest(
                "test@mail.com",
                "12345678",
                "Danny_Black"
        );

        // Act & Assert
        mockMvc.perform(post("/api/v1/user")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(mapper.writeValueAsString(duplicateRequest)))
                .andExpectAll(
                        status().isConflict(),
                        content().contentType(MediaType.APPLICATION_JSON),
                        jsonPath("$.error").value("User with this username already exists")
                );

        assertThat(userRepository.count()).isEqualTo(1);
    }

    @Test
    void should_TopUpBalanceAndPublishEvent_When_TopUpBalanceRequestIsValid() throws Exception {
        // Arrange
        UserEntity user = userRepository.save(UserEntity.builder()
                .username("test@mail.com")
                .password("12345")
                .name("Danny")
                .balance(new BigDecimal("90.00"))
                .build());

        TopUpBalanceRequest request = new TopUpBalanceRequest(
                user.getId(),
                new BigDecimal("10.00")
        );

        // Act
        mockMvc.perform(patch("/api/v1/user/balance/top-up")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(mapper.writeValueAsString(request)))
                .andExpectAll(
                        status().isOk(),
                        content().contentType(MediaType.APPLICATION_JSON),
                        jsonPath("$.name").value("Danny"),
                        jsonPath("$.balance").value(100.00)
                );

        String topic = env.getRequiredProperty("r-payment-w-user.topic.name");
        ConsumerRecord<String, String> record = await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(topic, user.getId().toString()),
                        Objects::nonNull
                );

        // Assert
        assertThat(record.key()).isEqualTo(user.getId().toString());
        assertThat(record.value()).isNotNull();
        assertThat(record.headers().lastHeader("message_id")).isNotNull();
        assertThat(record.headers().lastHeader("__TypeId__")).isNotNull();
        assertThat(new String(record.headers().lastHeader("__TypeId__").value(), StandardCharsets.UTF_8))
                .isEqualTo(UserBalanceCreditedEvent.class.getName());

        UserBalanceCreditedEvent event = mapper.readValue(record.value(), UserBalanceCreditedEvent.class);
        assertThat(event.userId()).isEqualTo(user.getId());
        assertThat(event.email()).isEqualTo(user.getUsername());
        assertThat(event.amount()).isEqualByComparingTo(request.amount());

        UserEntity updatedUser = userRepository.findById(user.getId())
                .orElseThrow(() -> new AssertionError("Пользователь не найден в БД"));
        assertThat(updatedUser.getBalance()).isEqualByComparingTo(new BigDecimal("100.00"));
        assertThat(updatedUser.getVersion()).isEqualTo(1);
    }

    @Test
    void should_ReturnNotFoundAndNotPublishEvent_When_UserDoesNotExistDuringTopUp() throws Exception {
        // Arrange
        TopUpBalanceRequest request = new TopUpBalanceRequest(
                UUID.randomUUID(),
                new BigDecimal("10.00")
        );

        String topic = env.getRequiredProperty("r-payment-w-user.topic.name");

        // Act & Assert
        mockMvc.perform(patch("/api/v1/user/balance/top-up")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(mapper.writeValueAsString(request)))
                .andExpectAll(
                        status().isNotFound(),
                        content().contentType(MediaType.APPLICATION_JSON),
                        jsonPath("$.error").value("User with id " + request.userId() + " not found")
                );

        await()
                .during(Duration.ofSeconds(2))
                .atMost(Duration.ofSeconds(3))
                .pollInterval(Duration.ofMillis(100))
                .untilAsserted(() ->
                        assertThat(kafkaCollector.find(topic, request.userId().toString())).isNull()
                );
    }
}
