package by.pressf.userms.it.kafka.listener;

import by.pressf.core.dto.orchestration.commands.user.CancelUserBalanceDebitCommand;
import by.pressf.core.dto.orchestration.commands.user.DebitUserBalanceCommand;
import by.pressf.core.dto.orchestration.events.user.UserBalanceDebitCancelFailedEvent;
import by.pressf.core.dto.orchestration.events.user.UserBalanceDebitCanceledEvent;
import by.pressf.core.dto.orchestration.events.user.UserBalanceDebitFailedEvent;
import by.pressf.core.dto.orchestration.events.user.UserBalanceDebitedEvent;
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

public class UserCommandsTopicIT extends BaseIT {
    @BeforeEach
    void setUp() {
        reset(userRepository);
        kafkaCollector.clear();
        eventRepository.deleteAll();
        userRepository.deleteAll();
    }

    @Test
    void should_DebitBalanceAndPublishSuccessfulEvent_When_DebitCommandIsValid() {
        // Arrange
        UserEntity user = userRepository.save(UserEntity.builder()
                .username("test@mail.com")
                .password("12345")
                .name("Danny")
                .balance(new BigDecimal("100.00"))
                .build());

        UUID messageId = UUID.randomUUID();
        DebitUserBalanceCommand command = new DebitUserBalanceCommand(
                UUID.randomUUID(),
                user.getId(),
                user.getUsername(),
                new BigDecimal("10.00")
        );

        // Act
        sendMessage(env.getRequiredProperty("user.commands.topic.name"), command.orderId().toString(),
                command, messageId);

        String topic = env.getRequiredProperty("successful-events.topic.name");
        String dltTopic = env.getRequiredProperty("user.dlt.name");
        ConsumerRecord<String, String> record = await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(topic, command.orderId().toString()),
                        Objects::nonNull
                );

        // Assert
        assertThat(record.key()).isEqualTo(command.orderId().toString());
        assertThat(record.value()).isNotNull();
        assertThat(record.headers().lastHeader("message_id")).isNotNull();
        assertThat(record.headers().lastHeader("__TypeId__")).isNotNull();
        assertThat(new String(record.headers().lastHeader("__TypeId__").value(), StandardCharsets.UTF_8))
                .isEqualTo(UserBalanceDebitedEvent.class.getName());

        UserBalanceDebitedEvent event = mapper.readValue(record.value(), UserBalanceDebitedEvent.class);
        assertThat(event.orderId()).isEqualTo(command.orderId());
        assertThat(event.userId()).isEqualTo(command.userId());
        assertThat(event.username()).isEqualTo(command.username());
        assertThat(event.amount()).isEqualByComparingTo(command.amount());

        UserEntity updatedUser = userRepository.findById(user.getId())
                .orElseThrow(() -> new AssertionError("Пользователь не найден в БД"));
        assertThat(updatedUser.getBalance()).isEqualByComparingTo(new BigDecimal("90.00"));
        assertThat(eventRepository.existsById(messageId)).isTrue();
        assertThat(kafkaCollector.find(dltTopic, command.orderId().toString())).isNull();
    }

    @Test
    void should_IgnoreDuplicateMessage_When_SameDebitCommandSentTwice() {
        // Arrange
        UserEntity user = userRepository.save(UserEntity.builder()
                .username("test@mail.com")
                .password("12345")
                .name("Danny")
                .balance(new BigDecimal("100.00"))
                .build());

        UUID messageId = UUID.randomUUID();
        DebitUserBalanceCommand command = new DebitUserBalanceCommand(
                UUID.randomUUID(),
                user.getId(),
                user.getUsername(),
                new BigDecimal("10.00")
        );

        String commandsTopic = env.getRequiredProperty("user.commands.topic.name");
        String successTopic = env.getRequiredProperty("successful-events.topic.name");
        String errorsTopic = env.getRequiredProperty("errors-successful-events.topic.name");
        String dltTopic = env.getRequiredProperty("user.dlt.name");

        // Act
        sendMessage(commandsTopic, command.orderId().toString(), command, messageId);
        await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(successTopic, command.orderId().toString()),
                        Objects::nonNull
                );

        sendMessage(commandsTopic, command.orderId().toString(), command, messageId);

        // Assert
        await()
                .during(Duration.ofSeconds(3))
                .atMost(Duration.ofSeconds(4))
                .pollInterval(Duration.ofMillis(100))
                .untilAsserted(() -> {
                    assertThat(kafkaCollector.findAll(successTopic, command.orderId().toString())).hasSize(1);
                    assertThat(kafkaCollector.find(errorsTopic, command.orderId().toString())).isNull();
                    assertThat(kafkaCollector.find(dltTopic, command.orderId().toString())).isNull();
                });

        UserEntity updatedUser = userRepository.findById(user.getId())
                .orElseThrow(() -> new AssertionError("Пользователь не найден в БД"));
        assertThat(updatedUser.getBalance()).isEqualByComparingTo(new BigDecimal("90.00"));
    }

    @Test
    void should_PublishToErrorsSuccessfulAndDltWithoutRetries_When_InsufficientBalanceDuringDebit() {
        // Arrange
        UserEntity user = userRepository.save(UserEntity.builder()
                .username("test@mail.com")
                .password("12345")
                .name("Danny")
                .balance(new BigDecimal("1.00"))
                .build());
        clearInvocations(userRepository);

        UUID messageId = UUID.randomUUID();
        DebitUserBalanceCommand command = new DebitUserBalanceCommand(
                UUID.randomUUID(),
                user.getId(),
                user.getUsername(),
                new BigDecimal("10.00")
        );

        String errorsTopic = env.getRequiredProperty("errors-successful-events.topic.name");
        String dltTopic = env.getRequiredProperty("user.dlt.name");

        // Act
        sendMessage(env.getRequiredProperty("user.commands.topic.name"), command.orderId().toString(),
                command, messageId);

        ConsumerRecord<String, String> errorRecord = await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(errorsTopic, command.orderId().toString()),
                        Objects::nonNull
                );

        ConsumerRecord<String, String> dltRecord = await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(dltTopic, command.orderId().toString()),
                        Objects::nonNull
                );

        // Assert
        verify(userRepository, times(1)).findById(user.getId());
        verify(userRepository, never()).save(any());

        assertThat(errorRecord.key()).isEqualTo(command.orderId().toString());
        assertThat(errorRecord.value()).isNotNull();
        assertThat(errorRecord.headers().lastHeader("message_id")).isNotNull();

        UserBalanceDebitFailedEvent failedEvent =
                mapper.readValue(errorRecord.value(), UserBalanceDebitFailedEvent.class);
        assertThat(failedEvent.orderId()).isEqualTo(command.orderId());
        assertThat(failedEvent.username()).isEqualTo(command.username());

        assertThat(dltRecord.key()).isEqualTo(command.orderId().toString());
        assertThat(dltRecord.headers().lastHeader("message_id")).isNotNull();
        assertThat(new String(dltRecord.headers().lastHeader("message_id").value(), StandardCharsets.UTF_8))
                .isEqualTo(messageId.toString());
        DebitUserBalanceCommand dltCommand = mapper.readValue(dltRecord.value(), DebitUserBalanceCommand.class);
        assertThat(dltCommand.orderId()).isEqualTo(command.orderId());
        assertThat(dltCommand.amount()).isEqualByComparingTo(command.amount());

        UserEntity unchangedUser = userRepository.findById(user.getId())
                .orElseThrow(() -> new AssertionError("Пользователь не найден в БД"));
        assertThat(unchangedUser.getBalance()).isEqualByComparingTo(new BigDecimal("1.00"));
        assertThat(eventRepository.existsById(messageId)).isFalse();
    }

    @Test
    void should_PublishToErrorsSuccessfulAndDltWithoutRetries_When_UserNotFoundDuringDebit() {
        // Arrange
        clearInvocations(userRepository);
        UUID messageId = UUID.randomUUID();
        DebitUserBalanceCommand command = new DebitUserBalanceCommand(
                UUID.randomUUID(),
                UUID.randomUUID(),
                "test@mail.com",
                new BigDecimal("10.00")
        );

        String errorsTopic = env.getRequiredProperty("errors-successful-events.topic.name");
        String dltTopic = env.getRequiredProperty("user.dlt.name");

        // Act
        sendMessage(env.getRequiredProperty("user.commands.topic.name"), command.orderId().toString(),
                command, messageId);

        ConsumerRecord<String, String> errorRecord = await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(errorsTopic, command.orderId().toString()),
                        Objects::nonNull
                );

        ConsumerRecord<String, String> dltRecord = await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(dltTopic, command.orderId().toString()),
                        Objects::nonNull
                );

        // Assert
        verify(userRepository, times(1)).findById(command.userId());
        verify(userRepository, never()).save(any());

        assertThat(errorRecord.key()).isEqualTo(command.orderId().toString());
        assertThat(errorRecord.value()).isNotNull();
        assertThat(errorRecord.headers().lastHeader("message_id")).isNotNull();

        UserBalanceDebitFailedEvent failedEvent =
                mapper.readValue(errorRecord.value(), UserBalanceDebitFailedEvent.class);
        assertThat(failedEvent.orderId()).isEqualTo(command.orderId());
        assertThat(failedEvent.username()).isEqualTo(command.username());

        assertThat(dltRecord.key()).isEqualTo(command.orderId().toString());
        assertThat(new String(dltRecord.headers().lastHeader("message_id").value(), StandardCharsets.UTF_8))
                .isEqualTo(messageId.toString());

        assertThat(eventRepository.existsById(messageId)).isFalse();
    }

    @Test
    void should_PublishToErrorsSuccessfulAndDltAfterRetries_When_OptimisticLockingFailureOccursDuringDebit() {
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
        DebitUserBalanceCommand command = new DebitUserBalanceCommand(
                UUID.randomUUID(),
                user.getId(),
                user.getUsername(),
                new BigDecimal("10.00")
        );

        String errorsTopic = env.getRequiredProperty("errors-successful-events.topic.name");
        String dltTopic = env.getRequiredProperty("user.dlt.name");

        // Act
        sendMessage(env.getRequiredProperty("user.commands.topic.name"), command.orderId().toString(),
                command, messageId);

        ConsumerRecord<String, String> errorRecord = await()
                .atMost(Duration.ofSeconds(15))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(errorsTopic, command.orderId().toString()),
                        Objects::nonNull
                );

        ConsumerRecord<String, String> dltRecord = await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(dltTopic, command.orderId().toString()),
                        Objects::nonNull
                );

        // Assert
        verify(userRepository, times(3))
                .save(argThat(u -> "test@mail.com".equals(u.getUsername())));

        assertThat(errorRecord.key()).isEqualTo(command.orderId().toString());
        assertThat(errorRecord.value()).isNotNull();
        assertThat(errorRecord.headers().lastHeader("message_id")).isNotNull();

        UserBalanceDebitFailedEvent failedEvent =
                mapper.readValue(errorRecord.value(), UserBalanceDebitFailedEvent.class);
        assertThat(failedEvent.orderId()).isEqualTo(command.orderId());
        assertThat(failedEvent.username()).isEqualTo(command.username());

        assertThat(dltRecord.key()).isEqualTo(command.orderId().toString());
        assertThat(new String(dltRecord.headers().lastHeader("message_id").value(), StandardCharsets.UTF_8))
                .isEqualTo(messageId.toString());

        UserEntity unchangedUser = userRepository.findById(user.getId())
                .orElseThrow(() -> new AssertionError("Пользователь не найден в БД"));
        assertThat(unchangedUser.getBalance()).isEqualByComparingTo(new BigDecimal("100.00"));
        assertThat(eventRepository.existsById(messageId)).isFalse();
    }

    @Test
    void should_RestoreBalanceAndPublishCompensatingEvent_When_CancelCommandIsValid() {
        // Arrange
        UserEntity user = userRepository.save(UserEntity.builder()
                .username("test@mail.com")
                .password("12345")
                .name("Danny")
                .balance(new BigDecimal("90.00"))
                .build());

        UUID messageId = UUID.randomUUID();
        CancelUserBalanceDebitCommand command = new CancelUserBalanceDebitCommand(
                UUID.randomUUID(),
                user.getId(),
                user.getUsername(),
                new BigDecimal("10.00")
        );

        // Act
        sendMessage(env.getRequiredProperty("user.commands.topic.name"), command.orderId().toString(),
                command, messageId);

        String topic = env.getRequiredProperty("compensating-events.topic.name");
        String dltTopic = env.getRequiredProperty("user.dlt.name");
        ConsumerRecord<String, String> record = await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(topic, command.orderId().toString()),
                        Objects::nonNull
                );

        // Assert
        assertThat(record.key()).isEqualTo(command.orderId().toString());
        assertThat(record.value()).isNotNull();
        assertThat(record.headers().lastHeader("message_id")).isNotNull();
        assertThat(record.headers().lastHeader("__TypeId__")).isNotNull();
        assertThat(new String(record.headers().lastHeader("__TypeId__").value(), StandardCharsets.UTF_8))
                .isEqualTo(UserBalanceDebitCanceledEvent.class.getName());

        UserBalanceDebitCanceledEvent event =
                mapper.readValue(record.value(), UserBalanceDebitCanceledEvent.class);
        assertThat(event.orderId()).isEqualTo(command.orderId());
        assertThat(event.username()).isEqualTo(command.username());

        UserEntity updatedUser = userRepository.findById(user.getId())
                .orElseThrow(() -> new AssertionError("Пользователь не найден в БД"));
        assertThat(updatedUser.getBalance()).isEqualByComparingTo(new BigDecimal("100.00"));
        assertThat(eventRepository.existsById(messageId)).isTrue();
        assertThat(kafkaCollector.find(dltTopic, command.orderId().toString())).isNull();
    }

    @Test
    void should_IgnoreDuplicateMessage_When_SameCancelCommandSentTwice() {
        // Arrange
        UserEntity user = userRepository.save(UserEntity.builder()
                .username("test@mail.com")
                .password("12345")
                .name("Danny")
                .balance(new BigDecimal("90.00"))
                .build());

        UUID messageId = UUID.randomUUID();
        CancelUserBalanceDebitCommand command = new CancelUserBalanceDebitCommand(
                UUID.randomUUID(),
                user.getId(),
                user.getUsername(),
                new BigDecimal("10.00")
        );

        String commandsTopic = env.getRequiredProperty("user.commands.topic.name");
        String compensatingTopic = env.getRequiredProperty("compensating-events.topic.name");
        String errorsTopic = env.getRequiredProperty("errors-compensating-events.topic.name");
        String dltTopic = env.getRequiredProperty("user.dlt.name");

        // Act
        sendMessage(commandsTopic, command.orderId().toString(), command, messageId);
        await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(compensatingTopic, command.orderId().toString()),
                        Objects::nonNull
                );

        sendMessage(commandsTopic, command.orderId().toString(), command, messageId);

        // Assert
        await()
                .during(Duration.ofSeconds(3))
                .atMost(Duration.ofSeconds(4))
                .pollInterval(Duration.ofMillis(100))
                .untilAsserted(() -> {
                    assertThat(kafkaCollector.findAll(compensatingTopic, command.orderId().toString())).hasSize(1);
                    assertThat(kafkaCollector.find(errorsTopic, command.orderId().toString())).isNull();
                    assertThat(kafkaCollector.find(dltTopic, command.orderId().toString())).isNull();
                });

        UserEntity updatedUser = userRepository.findById(user.getId())
                .orElseThrow(() -> new AssertionError("Пользователь не найден в БД"));
        assertThat(updatedUser.getBalance()).isEqualByComparingTo(new BigDecimal("100.00"));
    }

    @Test
    void should_PublishToErrorsCompensatingAndDltWithoutRetries_When_UserNotFoundDuringCancel() {
        // Arrange
        clearInvocations(userRepository);
        UUID messageId = UUID.randomUUID();
        CancelUserBalanceDebitCommand command = new CancelUserBalanceDebitCommand(
                UUID.randomUUID(),
                UUID.randomUUID(),
                "test@mail.com",
                new BigDecimal("10.00")
        );

        String errorsTopic = env.getRequiredProperty("errors-compensating-events.topic.name");
        String dltTopic = env.getRequiredProperty("user.dlt.name");

        // Act
        sendMessage(env.getRequiredProperty("user.commands.topic.name"), command.orderId().toString(),
                command, messageId);

        ConsumerRecord<String, String> errorRecord = await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(errorsTopic, command.orderId().toString()),
                        Objects::nonNull
                );

        ConsumerRecord<String, String> dltRecord = await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(dltTopic, command.orderId().toString()),
                        Objects::nonNull
                );

        // Assert
        verify(userRepository, times(1)).findById(command.userId());
        verify(userRepository, never()).save(any());

        assertThat(errorRecord.key()).isEqualTo(command.orderId().toString());
        assertThat(errorRecord.value()).isNotNull();
        assertThat(errorRecord.headers().lastHeader("message_id")).isNotNull();

        UserBalanceDebitCancelFailedEvent failedEvent =
                mapper.readValue(errorRecord.value(), UserBalanceDebitCancelFailedEvent.class);
        assertThat(failedEvent.orderId()).isEqualTo(command.orderId());
        assertThat(failedEvent.username()).isEqualTo(command.username());

        assertThat(dltRecord.key()).isEqualTo(command.orderId().toString());
        assertThat(new String(dltRecord.headers().lastHeader("message_id").value(), StandardCharsets.UTF_8))
                .isEqualTo(messageId.toString());

        assertThat(eventRepository.existsById(messageId)).isFalse();
    }

    @Test
    void should_PublishToErrorsCompensatingAndDltAfterRetries_When_OptimisticLockingFailureOccursDuringCancel() {
        // Arrange
        UserEntity user = userRepository.save(UserEntity.builder()
                .username("test@mail.com")
                .password("12345")
                .name("Danny")
                .balance(new BigDecimal("90.00"))
                .build());
        clearInvocations(userRepository);

        doThrow(new OptimisticLockingFailureException("!!!errors!!!")).when(userRepository)
                .save(argThat(u -> "test@mail.com".equals(u.getUsername())));

        UUID messageId = UUID.randomUUID();
        CancelUserBalanceDebitCommand command = new CancelUserBalanceDebitCommand(
                UUID.randomUUID(),
                user.getId(),
                user.getUsername(),
                new BigDecimal("10.00")
        );

        String errorsTopic = env.getRequiredProperty("errors-compensating-events.topic.name");
        String dltTopic = env.getRequiredProperty("user.dlt.name");

        // Act
        sendMessage(env.getRequiredProperty("user.commands.topic.name"), command.orderId().toString(),
                command, messageId);

        ConsumerRecord<String, String> errorRecord = await()
                .atMost(Duration.ofSeconds(15))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(errorsTopic, command.orderId().toString()),
                        Objects::nonNull
                );

        ConsumerRecord<String, String> dltRecord = await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(dltTopic, command.orderId().toString()),
                        Objects::nonNull
                );

        // Assert
        verify(userRepository, times(3))
                .save(argThat(u -> "test@mail.com".equals(u.getUsername())));

        assertThat(errorRecord.key()).isEqualTo(command.orderId().toString());
        assertThat(errorRecord.value()).isNotNull();
        assertThat(errorRecord.headers().lastHeader("message_id")).isNotNull();

        UserBalanceDebitCancelFailedEvent failedEvent =
                mapper.readValue(errorRecord.value(), UserBalanceDebitCancelFailedEvent.class);
        assertThat(failedEvent.orderId()).isEqualTo(command.orderId());
        assertThat(failedEvent.username()).isEqualTo(command.username());

        assertThat(dltRecord.key()).isEqualTo(command.orderId().toString());
        assertThat(new String(dltRecord.headers().lastHeader("message_id").value(), StandardCharsets.UTF_8))
                .isEqualTo(messageId.toString());

        UserEntity unchangedUser = userRepository.findById(user.getId())
                .orElseThrow(() -> new AssertionError("Пользователь не найден в БД"));
        assertThat(unchangedUser.getBalance()).isEqualByComparingTo(new BigDecimal("90.00"));
        assertThat(eventRepository.existsById(messageId)).isFalse();
    }
}
