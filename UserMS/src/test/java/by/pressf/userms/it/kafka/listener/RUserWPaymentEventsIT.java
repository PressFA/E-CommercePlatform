package by.pressf.userms.it.kafka.listener;

import by.pressf.core.dto.choreography.events.BalanceTopUpFailedEvent;
import by.pressf.core.dto.choreography.events.UserBalanceCreditFailedEvent;
import by.pressf.userms.dao.entity.UserEntity;
import by.pressf.userms.it.config.BaseIT;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.*;
import org.springframework.dao.OptimisticLockingFailureException;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Objects;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.*;

public class RUserWPaymentEventsIT extends BaseIT {
    @BeforeEach
    void setUp() {
        reset(userRepository);
        kafkaCollector.clear();
        eventRepository.deleteAll();
        userRepository.deleteAll();
    }

    @Test
    void should_CancelTopUpAndPublishEmailEvent_When_CreditFailedEventIsValid() {
        // Arrange
        UserEntity user = userRepository.save(UserEntity.builder()
                .username("test@mail.com")
                .password("12345")
                .name("Danny")
                .balance(new BigDecimal("110.00"))
                .build());

        UUID messageId = UUID.randomUUID();
        UserBalanceCreditFailedEvent event = new UserBalanceCreditFailedEvent(
                user.getId(),
                user.getUsername(),
                new BigDecimal("10.00")
        );

        // Act
        sendMessage(env.getRequiredProperty("r-user-w-payment.topic.name"), event.userId().toString(),
                event, messageId);

        String emailTopic = env.getRequiredProperty("r-email-w-user.topic.name");
        String dltTopic = env.getRequiredProperty("user.dlt.name");
        ConsumerRecord<String, String> record = await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(emailTopic, event.userId().toString()),
                        Objects::nonNull
                );

        // Assert
        assertThat(record.key()).isEqualTo(event.userId().toString());
        assertThat(record.value()).isNotNull();
        assertThat(record.headers().lastHeader("message_id")).isNotNull();
        assertThat(record.headers().lastHeader("__TypeId__")).isNotNull();
        assertThat(new String(record.headers().lastHeader("__TypeId__").value(), StandardCharsets.UTF_8))
                .isEqualTo(BalanceTopUpFailedEvent.class.getName());

        BalanceTopUpFailedEvent emailEvent = mapper.readValue(record.value(), BalanceTopUpFailedEvent.class);
        assertThat(emailEvent.email()).isEqualTo(event.email());
        assertThat(emailEvent.subject()).isEqualTo("Balance Top-Up Failed");
        assertThat(emailEvent.body()).contains(event.amount().toString());

        UserEntity updatedUser = userRepository.findById(user.getId())
                .orElseThrow(() -> new AssertionError("Пользователь не найден в БД"));
        assertThat(updatedUser.getBalance()).isEqualByComparingTo(new BigDecimal("100.00"));
        assertThat(eventRepository.existsById(messageId)).isTrue();
        assertThat(kafkaCollector.find(dltTopic, event.userId().toString())).isNull();
    }

    @Test
    void should_IgnoreDuplicateMessage_When_SameCreditFailedEventSentTwice() {
        // Arrange
        UserEntity user = userRepository.save(UserEntity.builder()
                .username("test@mail.com")
                .password("12345")
                .name("Danny")
                .balance(new BigDecimal("110.00"))
                .build());

        UUID messageId = UUID.randomUUID();
        UserBalanceCreditFailedEvent event = new UserBalanceCreditFailedEvent(
                user.getId(),
                user.getUsername(),
                new BigDecimal("10.00")
        );

        String inputTopic = env.getRequiredProperty("r-user-w-payment.topic.name");
        String emailTopic = env.getRequiredProperty("r-email-w-user.topic.name");
        String dltTopic = env.getRequiredProperty("user.dlt.name");

        // Act
        sendMessage(inputTopic, event.userId().toString(), event, messageId);
        await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(emailTopic, event.userId().toString()),
                        Objects::nonNull
                );

        sendMessage(inputTopic, event.userId().toString(), event, messageId);

        // Assert
        await()
                .during(Duration.ofSeconds(3))
                .atMost(Duration.ofSeconds(4))
                .pollInterval(Duration.ofMillis(100))
                .untilAsserted(() -> {
                    assertThat(kafkaCollector.findAll(emailTopic, event.userId().toString())).hasSize(1);
                    assertThat(kafkaCollector.find(dltTopic, event.userId().toString())).isNull();
                });

        UserEntity updatedUser = userRepository.findById(user.getId())
                .orElseThrow(() -> new AssertionError("Пользователь не найден в БД"));
        assertThat(updatedUser.getBalance()).isEqualByComparingTo(new BigDecimal("100.00"));
    }

    @Test
    void should_PublishToDltWithoutRetries_When_UserNotFoundDuringCancelTopUp() {
        // Arrange
        clearInvocations(userRepository);
        UUID messageId = UUID.randomUUID();
        UserBalanceCreditFailedEvent event = new UserBalanceCreditFailedEvent(
                UUID.randomUUID(),
                "test@mail.com",
                new BigDecimal("10.00")
        );

        String emailTopic = env.getRequiredProperty("r-email-w-user.topic.name");
        String dltTopic = env.getRequiredProperty("user.dlt.name");

        // Act
        sendMessage(env.getRequiredProperty("r-user-w-payment.topic.name"), event.userId().toString(),
                event, messageId);

        ConsumerRecord<String, String> dltRecord = await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(dltTopic, event.userId().toString()),
                        Objects::nonNull
                );

        // Assert
        verify(userRepository, times(1)).findById(event.userId());
        verify(userRepository, never()).save(any());

        assertThat(dltRecord.key()).isEqualTo(event.userId().toString());
        assertThat(dltRecord.value()).isNotNull();
        assertThat(dltRecord.headers().lastHeader("message_id")).isNotNull();
        assertThat(new String(dltRecord.headers().lastHeader("message_id").value(), StandardCharsets.UTF_8))
                .isEqualTo(messageId.toString());

        UserBalanceCreditFailedEvent failedEvent =
                mapper.readValue(dltRecord.value(), UserBalanceCreditFailedEvent.class);
        assertThat(failedEvent.userId()).isEqualTo(event.userId());
        assertThat(failedEvent.email()).isEqualTo(event.email());
        assertThat(failedEvent.amount()).isEqualByComparingTo(event.amount());

        assertThat(kafkaCollector.find(emailTopic, event.userId().toString())).isNull();
        assertThat(eventRepository.existsById(messageId)).isFalse();
    }

    @Test
    void should_PublishToDltAfterRetries_When_OptimisticLockingFailureOccursDuringCancelTopUp() {
        // Arrange
        UserEntity user = userRepository.save(UserEntity.builder()
                .username("test@mail.com")
                .password("12345")
                .name("Danny")
                .balance(new BigDecimal("100.00"))
                .build());
        clearInvocations(userRepository);

        doThrow(new OptimisticLockingFailureException("!!!errors!!!")).when(userRepository)
                .save(argThat(u -> "test@mail.com".equals(u.getUsername())));

        UUID messageId = UUID.randomUUID();
        UserBalanceCreditFailedEvent event = new UserBalanceCreditFailedEvent(
                user.getId(),
                user.getUsername(),
                new BigDecimal("10.00")
        );

        String emailTopic = env.getRequiredProperty("r-email-w-user.topic.name");
        String dltTopic = env.getRequiredProperty("user.dlt.name");

        // Act
        sendMessage(env.getRequiredProperty("r-user-w-payment.topic.name"), event.userId().toString(),
                event, messageId);

        ConsumerRecord<String, String> dltRecord = await()
                .atMost(Duration.ofSeconds(15))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(dltTopic, event.userId().toString()),
                        Objects::nonNull
                );

        // Assert
        verify(userRepository, times(3))
                .save(argThat(u -> "test@mail.com".equals(u.getUsername())));

        assertThat(dltRecord.key()).isEqualTo(event.userId().toString());
        assertThat(dltRecord.value()).isNotNull();
        assertThat(dltRecord.headers().lastHeader("message_id")).isNotNull();
        assertThat(new String(dltRecord.headers().lastHeader("message_id").value(), StandardCharsets.UTF_8))
                .isEqualTo(messageId.toString());

        UserBalanceCreditFailedEvent failedEvent =
                mapper.readValue(dltRecord.value(), UserBalanceCreditFailedEvent.class);
        assertThat(failedEvent.userId()).isEqualTo(event.userId());
        assertThat(failedEvent.email()).isEqualTo(event.email());
        assertThat(failedEvent.amount()).isEqualByComparingTo(event.amount());

        UserEntity unchangedUser = userRepository.findById(user.getId())
                .orElseThrow(() -> new AssertionError("Пользователь не найден в БД"));
        assertThat(unchangedUser.getBalance()).isEqualByComparingTo(new BigDecimal("100.00"));
        assertThat(kafkaCollector.find(emailTopic, event.userId().toString())).isNull();
        assertThat(eventRepository.existsById(messageId)).isFalse();
    }
}
