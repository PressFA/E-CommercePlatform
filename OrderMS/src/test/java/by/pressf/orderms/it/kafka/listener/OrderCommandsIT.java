package by.pressf.orderms.it.kafka.listener;

import by.pressf.core.dto.orchestration.commands.order.ConfirmOrderCommand;
import by.pressf.core.dto.orchestration.commands.order.RejectOrderCommand;
import by.pressf.core.dto.orchestration.events.order.OrderCompletedEvent;
import by.pressf.core.dto.orchestration.events.order.OrderCompletionFailedEvent;
import by.pressf.core.dto.orchestration.events.order.OrderRejectedEvent;
import by.pressf.core.dto.orchestration.events.order.OrderRejectionFailedEvent;
import by.pressf.orderms.dao.entity.OrderEntity;
import by.pressf.orderms.dao.entity.status.OrderStatus;
import by.pressf.orderms.it.config.BaseIT;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Objects;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.*;

public class OrderCommandsIT extends BaseIT {
    @BeforeEach
    void setUp() {
        reset(orderRepository, orderHistoryRepository);
        kafkaCollector.clear();
        eventRepository.deleteAll();
        orderHistoryRepository.deleteAll();
        orderRepository.deleteAll();
    }

    @Test
    void should_ApproveOrderAndPublishCompletedEvent_When_ConfirmCommandIsValid() {
        // Arrange
        OrderEntity order = orderRepository.save(OrderEntity.builder()
                .userId(UUID.randomUUID())
                .productId(UUID.randomUUID())
                .quantity(2)
                .status(OrderStatus.CREATED)
                .build());

        UUID messageId = UUID.randomUUID();
        ConfirmOrderCommand command = new ConfirmOrderCommand(
                order.getId(),
                order.getUserId(),
                "Danny_Black",
                new BigDecimal("250.00")
        );

        String orderCommandsTopic = env.getRequiredProperty("order.commands.topic.name");
        String successfulEventsTopic = env.getRequiredProperty("successful-events.topic.name");
        String dltTopic = env.getRequiredProperty("order.dlt.name");

        // Act
        sendMessage(orderCommandsTopic, command.orderId().toString(), command, messageId);

        ConsumerRecord<String, String> record = await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(successfulEventsTopic, command.orderId().toString()),
                        Objects::nonNull
                );

        // Assert
        assertThat(record.key()).isEqualTo(command.orderId().toString());
        assertThat(record.value()).isNotNull();
        assertThat(record.headers().lastHeader("message_id")).isNotNull();
        assertThat(record.headers().lastHeader("__TypeId__")).isNotNull();
        assertThat(new String(record.headers().lastHeader("__TypeId__").value(), StandardCharsets.UTF_8))
                .isEqualTo(OrderCompletedEvent.class.getName());

        OrderCompletedEvent event = mapper.readValue(record.value(), OrderCompletedEvent.class);
        assertThat(event.orderId()).isEqualTo(command.orderId());
        assertThat(event.username()).isEqualTo(command.username());

        OrderEntity updatedOrder = orderRepository.findById(order.getId())
                .orElseThrow(() -> new AssertionError("Заказ не найден в БД"));
        assertThat(updatedOrder.getStatus()).isEqualTo(OrderStatus.APPROVED);
        assertThat(eventRepository.existsById(messageId)).isTrue();
        assertThat(kafkaCollector.find(dltTopic, command.orderId().toString())).isNull();
    }

    @Test
    void should_IgnoreDuplicateMessage_When_SameConfirmCommandSentTwice() {
        // Arrange
        OrderEntity order = orderRepository.save(OrderEntity.builder()
                .userId(UUID.randomUUID())
                .productId(UUID.randomUUID())
                .quantity(2)
                .status(OrderStatus.CREATED)
                .build());

        UUID messageId = UUID.randomUUID();
        ConfirmOrderCommand command = new ConfirmOrderCommand(
                order.getId(),
                order.getUserId(),
                "Danny_Black",
                new BigDecimal("250.00")
        );

        String orderCommandsTopic = env.getRequiredProperty("order.commands.topic.name");
        String successfulEventsTopic = env.getRequiredProperty("successful-events.topic.name");
        String errorsTopic = env.getRequiredProperty("errors-successful-events.topic.name");
        String dltTopic = env.getRequiredProperty("order.dlt.name");

        // Act
        sendMessage(orderCommandsTopic, command.orderId().toString(), command, messageId);
        await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(successfulEventsTopic, command.orderId().toString()),
                        Objects::nonNull
                );

        sendMessage(orderCommandsTopic, command.orderId().toString(), command, messageId);

        // Assert
        await()
                .during(Duration.ofSeconds(3))
                .atMost(Duration.ofSeconds(4))
                .pollInterval(Duration.ofMillis(100))
                .untilAsserted(() -> {
                    assertThat(kafkaCollector.findAll(successfulEventsTopic, command.orderId().toString())).hasSize(1);
                    assertThat(kafkaCollector.find(errorsTopic, command.orderId().toString())).isNull();
                    assertThat(kafkaCollector.find(dltTopic, command.orderId().toString())).isNull();
                });
    }

    @Test
    void should_PublishToErrorsSuccessfulAndDltWithoutRetries_When_OrderNotFoundDuringConfirm() {
        // Arrange
        clearInvocations(orderRepository);
        UUID messageId = UUID.randomUUID();
        ConfirmOrderCommand command = new ConfirmOrderCommand(
                UUID.randomUUID(),
                UUID.randomUUID(),
                "Danny_Black",
                new BigDecimal("250.00")
        );

        String orderCommandsTopic = env.getRequiredProperty("order.commands.topic.name");
        String errorsSuccessfulTopic = env.getRequiredProperty("errors-successful-events.topic.name");
        String dltTopic = env.getRequiredProperty("order.dlt.name");

        // Act
        sendMessage(orderCommandsTopic, command.orderId().toString(), command, messageId);

        ConsumerRecord<String, String> errorRecord = await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(errorsSuccessfulTopic, command.orderId().toString()),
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
        verify(orderRepository, times(1)).findById(command.orderId());
        verify(orderRepository, never()).save(any());

        assertThat(errorRecord.key()).isEqualTo(command.orderId().toString());
        assertThat(errorRecord.value()).isNotNull();
        assertThat(errorRecord.headers().lastHeader("message_id")).isNotNull();

        OrderCompletionFailedEvent failedEvent =
                mapper.readValue(errorRecord.value(), OrderCompletionFailedEvent.class);
        assertThat(failedEvent.orderId()).isEqualTo(command.orderId());
        assertThat(failedEvent.userId()).isEqualTo(command.userId());
        assertThat(failedEvent.username()).isEqualTo(command.username());
        assertThat(failedEvent.amount()).isEqualByComparingTo(command.amount());

        assertThat(dltRecord.key()).isEqualTo(command.orderId().toString());
        assertThat(dltRecord.value()).isNotNull();
        assertThat(dltRecord.headers().lastHeader("message_id")).isNotNull();
        assertThat(new String(dltRecord.headers().lastHeader("message_id").value(), StandardCharsets.UTF_8))
                .isEqualTo(messageId.toString());

        ConfirmOrderCommand dltCommand = mapper.readValue(dltRecord.value(), ConfirmOrderCommand.class);
        assertThat(dltCommand.orderId()).isEqualTo(command.orderId());
        assertThat(dltCommand.amount()).isEqualByComparingTo(command.amount());

        assertThat(eventRepository.existsById(messageId)).isFalse();
    }

    @Test
    void should_RejectOrderAndPublishRejectedEvent_When_RejectCommandIsValid() {
        // Arrange
        OrderEntity order = orderRepository.save(OrderEntity.builder()
                .userId(UUID.randomUUID())
                .productId(UUID.randomUUID())
                .quantity(1)
                .status(OrderStatus.CREATED)
                .build());

        UUID messageId = UUID.randomUUID();
        RejectOrderCommand command = new RejectOrderCommand(
                order.getId(),
                "Danny_Black"
        );

        String orderCommandsTopic = env.getRequiredProperty("order.commands.topic.name");
        String compensatingEventsTopic = env.getRequiredProperty("compensating-events.topic.name");
        String dltTopic = env.getRequiredProperty("order.dlt.name");

        // Act
        sendMessage(orderCommandsTopic, command.orderId().toString(), command, messageId);

        ConsumerRecord<String, String> record = await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(compensatingEventsTopic, command.orderId().toString()),
                        Objects::nonNull
                );

        // Assert
        assertThat(record.key()).isEqualTo(command.orderId().toString());
        assertThat(record.value()).isNotNull();
        assertThat(record.headers().lastHeader("message_id")).isNotNull();
        assertThat(record.headers().lastHeader("__TypeId__")).isNotNull();
        assertThat(new String(record.headers().lastHeader("__TypeId__").value(), StandardCharsets.UTF_8))
                .isEqualTo(OrderRejectedEvent.class.getName());

        OrderRejectedEvent event = mapper.readValue(record.value(), OrderRejectedEvent.class);
        assertThat(event.orderId()).isEqualTo(command.orderId());
        assertThat(event.username()).isEqualTo(command.username());

        OrderEntity updatedOrder = orderRepository.findById(order.getId())
                .orElseThrow(() -> new AssertionError("Заказ не найден в БД"));
        assertThat(updatedOrder.getStatus()).isEqualTo(OrderStatus.REJECTED);
        assertThat(eventRepository.existsById(messageId)).isTrue();
        assertThat(kafkaCollector.find(dltTopic, command.orderId().toString())).isNull();
    }

    @Test
    void should_IgnoreDuplicateMessage_When_SameRejectCommandSentTwice() {
        // Arrange
        OrderEntity order = orderRepository.save(OrderEntity.builder()
                .userId(UUID.randomUUID())
                .productId(UUID.randomUUID())
                .quantity(1)
                .status(OrderStatus.CREATED)
                .build());

        UUID messageId = UUID.randomUUID();
        RejectOrderCommand command = new RejectOrderCommand(
                order.getId(),
                "Danny_Black"
        );

        String orderCommandsTopic = env.getRequiredProperty("order.commands.topic.name");
        String compensatingEventsTopic = env.getRequiredProperty("compensating-events.topic.name");
        String errorsTopic = env.getRequiredProperty("errors-compensating-events.topic.name");
        String dltTopic = env.getRequiredProperty("order.dlt.name");

        // Act
        sendMessage(orderCommandsTopic, command.orderId().toString(), command, messageId);
        await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(compensatingEventsTopic, command.orderId().toString()),
                        Objects::nonNull
                );

        sendMessage(orderCommandsTopic, command.orderId().toString(), command, messageId);

        // Assert
        await()
                .during(Duration.ofSeconds(3))
                .atMost(Duration.ofSeconds(4))
                .pollInterval(Duration.ofMillis(100))
                .untilAsserted(() -> {
                    assertThat(kafkaCollector.findAll(compensatingEventsTopic, command.orderId().toString())).hasSize(1);
                    assertThat(kafkaCollector.find(errorsTopic, command.orderId().toString())).isNull();
                    assertThat(kafkaCollector.find(dltTopic, command.orderId().toString())).isNull();
                });
    }

    @Test
    void should_PublishToErrorsCompensatingAndDltWithoutRetries_When_OrderNotFoundDuringReject() {
        // Arrange
        clearInvocations(orderRepository);
        UUID messageId = UUID.randomUUID();
        RejectOrderCommand command = new RejectOrderCommand(
                UUID.randomUUID(),
                "Danny_Black"
        );

        String orderCommandsTopic = env.getRequiredProperty("order.commands.topic.name");
        String errorsCompensatingTopic = env.getRequiredProperty("errors-compensating-events.topic.name");
        String dltTopic = env.getRequiredProperty("order.dlt.name");

        // Act
        sendMessage(orderCommandsTopic, command.orderId().toString(), command, messageId);

        ConsumerRecord<String, String> errorRecord = await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(errorsCompensatingTopic, command.orderId().toString()),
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
        verify(orderRepository, times(1)).findById(command.orderId());
        verify(orderRepository, never()).save(any());

        assertThat(errorRecord.key()).isEqualTo(command.orderId().toString());
        assertThat(errorRecord.value()).isNotNull();
        assertThat(errorRecord.headers().lastHeader("message_id")).isNotNull();

        OrderRejectionFailedEvent failedEvent =
                mapper.readValue(errorRecord.value(), OrderRejectionFailedEvent.class);
        assertThat(failedEvent.orderId()).isEqualTo(command.orderId());
        assertThat(failedEvent.username()).isEqualTo(command.username());

        assertThat(dltRecord.key()).isEqualTo(command.orderId().toString());
        assertThat(dltRecord.value()).isNotNull();
        assertThat(dltRecord.headers().lastHeader("message_id")).isNotNull();
        assertThat(new String(dltRecord.headers().lastHeader("message_id").value(), StandardCharsets.UTF_8))
                .isEqualTo(messageId.toString());

        RejectOrderCommand dltCommand = mapper.readValue(dltRecord.value(), RejectOrderCommand.class);
        assertThat(dltCommand.orderId()).isEqualTo(command.orderId());
        assertThat(dltCommand.username()).isEqualTo(command.username());

        assertThat(eventRepository.existsById(messageId)).isFalse();
    }
}
