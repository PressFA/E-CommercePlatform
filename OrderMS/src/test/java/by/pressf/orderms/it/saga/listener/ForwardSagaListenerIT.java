package by.pressf.orderms.it.saga.listener;

import by.pressf.core.dto.orchestration.commands.emailnotification.SendEmailOrderCommand;
import by.pressf.core.dto.orchestration.commands.order.ConfirmOrderCommand;
import by.pressf.core.dto.orchestration.commands.payment.ChargePaymentCommand;
import by.pressf.core.dto.orchestration.commands.product.ReserveProductCommand;
import by.pressf.core.dto.orchestration.commands.user.DebitUserBalanceCommand;
import by.pressf.core.dto.orchestration.events.order.OrderCompletedEvent;
import by.pressf.core.dto.orchestration.events.order.OrderCreatedEvent;
import by.pressf.core.dto.orchestration.events.payment.PaymentChargedEvent;
import by.pressf.core.dto.orchestration.events.product.ProductReservedEvent;
import by.pressf.core.dto.orchestration.events.user.UserBalanceDebitedEvent;
import by.pressf.orderms.dao.entity.OrderEntity;
import by.pressf.orderms.dao.entity.OrderHistoryEntity;
import by.pressf.orderms.dao.entity.status.OrderHistoryStatus;
import by.pressf.orderms.dao.entity.status.OrderStatus;
import by.pressf.orderms.it.config.BaseIT;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.*;
import org.springframework.dao.DataAccessResourceFailureException;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.*;

public class ForwardSagaListenerIT extends BaseIT {
    @BeforeEach
    void setUp() {
        reset(orderRepository, orderHistoryRepository);
        kafkaCollector.clear();
        eventRepository.deleteAll();
        orderHistoryRepository.deleteAll();
        orderRepository.deleteAll();
    }

    @Test
    void should_PublishReserveProductCommandAndSaveHistory_When_OrderCreatedEventIsValid() {
        // Arrange
        UUID orderId = UUID.randomUUID();
        UUID userId = UUID.randomUUID();
        UUID productId = UUID.randomUUID();
        UUID messageId = UUID.randomUUID();

        OrderCreatedEvent event = new OrderCreatedEvent(orderId, userId, "user@test.com", productId, 2);

        String inputTopic = env.getRequiredProperty("successful-events.topic.name");
        String outputTopic = env.getRequiredProperty("product.commands.topic.name");
        String dltTopic = env.getRequiredProperty("order.dlt.name");

        // Act
        sendMessage(inputTopic, event.orderId().toString(), event, messageId);

        ConsumerRecord<String, String> record = await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(outputTopic, event.orderId().toString()),
                        Objects::nonNull
                );

        // Assert
        assertThat(record.key()).isEqualTo(orderId.toString());
        assertThat(record.value()).isNotNull();
        assertThat(record.headers().lastHeader("message_id")).isNotNull();
        assertThat(record.headers().lastHeader("__TypeId__")).isNotNull();
        assertThat(new String(record.headers().lastHeader("__TypeId__").value(), StandardCharsets.UTF_8))
                .isEqualTo(ReserveProductCommand.class.getName());

        ReserveProductCommand command = mapper.readValue(record.value(), ReserveProductCommand.class);
        assertThat(command.orderId()).isEqualTo(orderId);
        assertThat(command.productId()).isEqualTo(productId);
        assertThat(command.userId()).isEqualTo(userId);
        assertThat(command.username()).isEqualTo("user@test.com");
        assertThat(command.quantity()).isEqualTo(2);

        List<OrderHistoryEntity> history = orderHistoryRepository.findAll().stream()
                .filter(h -> orderId.equals(h.getOrderId()))
                .toList();
        assertThat(history).hasSize(1);
        assertThat(history.getFirst().getStatus()).isEqualTo(OrderHistoryStatus.SUCCESS);
        assertThat(history.getFirst().getReason())
                .isEqualTo("OrderMS: starting to form an order for the user");

        assertThat(eventRepository.existsById(messageId)).isTrue();
        assertThat(kafkaCollector.find(dltTopic, orderId.toString())).isNull();
    }

    @Test
    void should_IgnoreDuplicateMessage_When_SameOrderCreatedEventSentTwice() {
        // Arrange
        UUID orderId = UUID.randomUUID();
        UUID messageId = UUID.randomUUID();
        OrderCreatedEvent event = new OrderCreatedEvent(
                orderId, UUID.randomUUID(), "user@test.com", UUID.randomUUID(), 2
        );

        String inputTopic = env.getRequiredProperty("successful-events.topic.name");
        String outputTopic = env.getRequiredProperty("product.commands.topic.name");
        String dltTopic = env.getRequiredProperty("order.dlt.name");

        // Act
        sendMessage(inputTopic, orderId.toString(), event, messageId);
        await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(outputTopic, orderId.toString()),
                        Objects::nonNull
                );

        sendMessage(inputTopic, orderId.toString(), event, messageId);

        // Assert
        await()
                .during(Duration.ofSeconds(3))
                .atMost(Duration.ofSeconds(4))
                .pollInterval(Duration.ofMillis(100))
                .untilAsserted(() -> {
                    assertThat(kafkaCollector.findAll(outputTopic, orderId.toString())).hasSize(1);
                    assertThat(kafkaCollector.find(dltTopic, orderId.toString())).isNull();
                });

        List<OrderHistoryEntity> history = orderHistoryRepository.findAll().stream()
                .filter(h -> orderId.equals(h.getOrderId()))
                .toList();
        assertThat(history).hasSize(1);
    }

    @Test
    void should_PublishChargePaymentCommandAndSaveHistory_When_ProductReservedEventIsValid() {
        // Arrange
        UUID orderId = UUID.randomUUID();
        UUID userId = UUID.randomUUID();
        UUID messageId = UUID.randomUUID();
        ProductReservedEvent event = new ProductReservedEvent(orderId, userId, "user@test.com", BigDecimal.TEN);

        String inputTopic = env.getRequiredProperty("successful-events.topic.name");
        String outputTopic = env.getRequiredProperty("payment.commands.topic.name");
        String dltTopic = env.getRequiredProperty("order.dlt.name");

        // Act
        sendMessage(inputTopic, orderId.toString(), event, messageId);

        ConsumerRecord<String, String> record = await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(outputTopic, orderId.toString()),
                        Objects::nonNull
                );

        // Assert
        assertThat(record.key()).isEqualTo(orderId.toString());
        assertThat(record.headers().lastHeader("message_id")).isNotNull();
        assertThat(new String(record.headers().lastHeader("__TypeId__").value(), StandardCharsets.UTF_8))
                .isEqualTo(ChargePaymentCommand.class.getName());

        ChargePaymentCommand command = mapper.readValue(record.value(), ChargePaymentCommand.class);
        assertThat(command.orderId()).isEqualTo(orderId);
        assertThat(command.userId()).isEqualTo(userId);
        assertThat(command.username()).isEqualTo("user@test.com");
        assertThat(command.amount()).isEqualByComparingTo(BigDecimal.TEN);

        List<OrderHistoryEntity> history = orderHistoryRepository.findAll().stream()
                .filter(h -> orderId.equals(h.getOrderId()))
                .toList();
        assertThat(history).hasSize(1);
        assertThat(history.getFirst().getStatus()).isEqualTo(OrderHistoryStatus.SUCCESS);
        assertThat(history.getFirst().getReason()).isEqualTo("ProductMS: the product is reserved");

        assertThat(eventRepository.existsById(messageId)).isTrue();
        assertThat(kafkaCollector.find(dltTopic, orderId.toString())).isNull();
    }

    @Test
    void should_PublishDebitUserBalanceCommandAndSaveHistory_When_PaymentChargedEventIsValid() {
        // Arrange
        UUID orderId = UUID.randomUUID();
        UUID userId = UUID.randomUUID();
        UUID messageId = UUID.randomUUID();
        PaymentChargedEvent event = new PaymentChargedEvent(orderId, userId, "user@test.com", BigDecimal.TEN);

        String inputTopic = env.getRequiredProperty("successful-events.topic.name");
        String outputTopic = env.getRequiredProperty("user.commands.topic.name");
        String dltTopic = env.getRequiredProperty("order.dlt.name");

        // Act
        sendMessage(inputTopic, orderId.toString(), event, messageId);

        ConsumerRecord<String, String> record = await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(outputTopic, orderId.toString()),
                        Objects::nonNull
                );

        // Assert
        assertThat(record.key()).isEqualTo(orderId.toString());
        assertThat(record.headers().lastHeader("message_id")).isNotNull();
        assertThat(new String(record.headers().lastHeader("__TypeId__").value(), StandardCharsets.UTF_8))
                .isEqualTo(DebitUserBalanceCommand.class.getName());

        DebitUserBalanceCommand command = mapper.readValue(record.value(), DebitUserBalanceCommand.class);
        assertThat(command.orderId()).isEqualTo(orderId);
        assertThat(command.userId()).isEqualTo(userId);
        assertThat(command.username()).isEqualTo("user@test.com");
        assertThat(command.amount()).isEqualByComparingTo(BigDecimal.TEN);

        List<OrderHistoryEntity> history = orderHistoryRepository.findAll().stream()
                .filter(h -> orderId.equals(h.getOrderId()))
                .toList();
        assertThat(history).hasSize(1);
        assertThat(history.getFirst().getStatus()).isEqualTo(OrderHistoryStatus.SUCCESS);
        assertThat(history.getFirst().getReason()).isEqualTo("PaymentMS: the payment was successful");

        assertThat(eventRepository.existsById(messageId)).isTrue();
        assertThat(kafkaCollector.find(dltTopic, orderId.toString())).isNull();
    }

    @Test
    void should_PublishConfirmOrderCommandAndSaveHistory_When_UserBalanceDebitedEventIsValid() {
        // Arrange
        OrderEntity order = orderRepository.save(OrderEntity.builder()
                .userId(UUID.randomUUID())
                .productId(UUID.randomUUID())
                .quantity(5)
                .status(OrderStatus.CREATED)
                .build());

        UUID orderId = order.getId();
        UUID messageId = UUID.randomUUID();
        UserBalanceDebitedEvent event = new UserBalanceDebitedEvent(
                orderId, order.getUserId(), "user@test.com", BigDecimal.TEN
        );

        String inputTopic = env.getRequiredProperty("successful-events.topic.name");
        String outputTopic = env.getRequiredProperty("order.commands.topic.name");
        String dltTopic = env.getRequiredProperty("order.dlt.name");

        // Act
        sendMessage(inputTopic, orderId.toString(), event, messageId);

        ConsumerRecord<String, String> record = await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(outputTopic, orderId.toString()),
                        Objects::nonNull
                );

        // Assert
        assertThat(record.key()).isEqualTo(orderId.toString());
        assertThat(record.headers().lastHeader("message_id")).isNotNull();
        assertThat(new String(record.headers().lastHeader("__TypeId__").value(), StandardCharsets.UTF_8))
                .isEqualTo(ConfirmOrderCommand.class.getName());

        ConfirmOrderCommand command = mapper.readValue(record.value(), ConfirmOrderCommand.class);
        assertThat(command.orderId()).isEqualTo(orderId);
        assertThat(command.userId()).isEqualTo(order.getUserId());
        assertThat(command.username()).isEqualTo("user@test.com");
        assertThat(command.amount()).isEqualByComparingTo(BigDecimal.TEN);

        List<OrderHistoryEntity> history = orderHistoryRepository.findAll().stream()
                .filter(h -> orderId.equals(h.getOrderId()))
                .toList();
        assertThat(history).anySatisfy(h -> {
            assertThat(h.getStatus()).isEqualTo(OrderHistoryStatus.SUCCESS);
            assertThat(h.getReason()).isEqualTo("UserMS: the user's balance has been successfully changed");
        });

        assertThat(eventRepository.existsById(messageId)).isTrue();
        assertThat(kafkaCollector.find(dltTopic, orderId.toString())).isNull();
    }

    @Test
    void should_PublishSendEmailCommandAndSaveHistory_When_OrderCompletedEventIsValid() {
        // Arrange
        UUID orderId = UUID.randomUUID();
        UUID messageId = UUID.randomUUID();
        OrderCompletedEvent event = new OrderCompletedEvent(orderId, "user@test.com");

        String inputTopic = env.getRequiredProperty("successful-events.topic.name");
        String outputTopic = env.getRequiredProperty("email-notification.commands.topic.name");
        String dltTopic = env.getRequiredProperty("order.dlt.name");

        // Act
        sendMessage(inputTopic, orderId.toString(), event, messageId);

        ConsumerRecord<String, String> record = await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(outputTopic, orderId.toString()),
                        Objects::nonNull
                );

        // Assert
        assertThat(record.key()).isEqualTo(orderId.toString());
        assertThat(record.headers().lastHeader("message_id")).isNotNull();
        assertThat(new String(record.headers().lastHeader("__TypeId__").value(), StandardCharsets.UTF_8))
                .isEqualTo(SendEmailOrderCommand.class.getName());
        assertThat(mapper.readValue(record.value(), SendEmailOrderCommand.class)).isNotNull();
        assertThat(record.value()).contains("user@test.com", "The order has been placed!", orderId.toString());

        List<OrderHistoryEntity> history = orderHistoryRepository.findAll().stream()
                .filter(h -> orderId.equals(h.getOrderId()))
                .toList();
        assertThat(history).hasSize(2);
        assertThat(history).allSatisfy(h -> assertThat(h.getStatus()).isEqualTo(OrderHistoryStatus.SUCCESS));
        assertThat(history)
                .extracting(OrderHistoryEntity::getReason)
                .containsExactlyInAnyOrder(
                        "OrderMS: The order status has been successfully changed to APPROVED",
                        "OrderSaga: saga has completed its work"
                );

        assertThat(eventRepository.existsById(messageId)).isTrue();
        assertThat(kafkaCollector.find(dltTopic, orderId.toString())).isNull();
    }

    @Test
    void should_PublishToDltWithoutRetries_When_DataAccessExceptionOccursDuringOrderCreated() {
        // Arrange
        UUID orderId = UUID.randomUUID();
        UUID messageId = UUID.randomUUID();
        OrderCreatedEvent event = new OrderCreatedEvent(
                orderId, UUID.randomUUID(), "user@test.com", UUID.randomUUID(), 2
        );

        doThrow(new DataAccessResourceFailureException ("Database write failed"))
                .when(orderHistoryRepository)
                .save(argThat(h -> orderId.equals(h.getOrderId())));

        String inputTopic = env.getRequiredProperty("successful-events.topic.name");
        String outputTopic = env.getRequiredProperty("product.commands.topic.name");
        String dltTopic = env.getRequiredProperty("order.dlt.name");

        // Act
        sendMessage(inputTopic, orderId.toString(), event, messageId);

        ConsumerRecord<String, String> dltRecord = await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(dltTopic, orderId.toString()),
                        Objects::nonNull
                );

        // Assert
        verify(orderHistoryRepository, times(1)).save(argThat(h -> orderId.equals(h.getOrderId())));

        assertThat(dltRecord.key()).isEqualTo(orderId.toString());
        assertThat(new String(dltRecord.headers().lastHeader("message_id").value(), StandardCharsets.UTF_8))
                .isEqualTo(messageId.toString());

        OrderCreatedEvent dltEvent = mapper.readValue(dltRecord.value(), OrderCreatedEvent.class);
        assertThat(dltEvent.orderId()).isEqualTo(orderId);
        assertThat(dltEvent.username()).isEqualTo("user@test.com");

        assertThat(kafkaCollector.find(outputTopic, orderId.toString())).isNull();
        assertThat(eventRepository.existsById(messageId)).isFalse();
    }

    @Test
    void should_PublishToDltWithoutRetries_When_DataAccessExceptionOccursDuringProductReserved() {
        // Arrange
        UUID orderId = UUID.randomUUID();
        UUID messageId = UUID.randomUUID();
        ProductReservedEvent event = new ProductReservedEvent(orderId, UUID.randomUUID(), "user@test.com", BigDecimal.TEN);

        doThrow(new DataAccessResourceFailureException ("Database write failed"))
                .when(orderHistoryRepository)
                .save(argThat(h -> orderId.equals(h.getOrderId())));

        String inputTopic = env.getRequiredProperty("successful-events.topic.name");
        String outputTopic = env.getRequiredProperty("payment.commands.topic.name");
        String dltTopic = env.getRequiredProperty("order.dlt.name");

        // Act
        sendMessage(inputTopic, orderId.toString(), event, messageId);

        ConsumerRecord<String, String> dltRecord = await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(dltTopic, orderId.toString()),
                        Objects::nonNull
                );

        // Assert
        verify(orderHistoryRepository, times(1)).save(argThat(h -> orderId.equals(h.getOrderId())));

        assertThat(dltRecord.key()).isEqualTo(orderId.toString());
        assertThat(new String(dltRecord.headers().lastHeader("message_id").value(), StandardCharsets.UTF_8))
                .isEqualTo(messageId.toString());

        ProductReservedEvent dltEvent = mapper.readValue(dltRecord.value(), ProductReservedEvent.class);
        assertThat(dltEvent.orderId()).isEqualTo(orderId);
        assertThat(dltEvent.username()).isEqualTo("user@test.com");

        assertThat(kafkaCollector.find(outputTopic, orderId.toString())).isNull();
        assertThat(eventRepository.existsById(messageId)).isFalse();
    }

    @Test
    void should_PublishToDltWithoutRetries_When_DataAccessExceptionOccursDuringPaymentCharged() {
        // Arrange
        UUID orderId = UUID.randomUUID();
        UUID messageId = UUID.randomUUID();
        PaymentChargedEvent event = new PaymentChargedEvent(orderId, UUID.randomUUID(), "user@test.com", BigDecimal.TEN);

        doThrow(new DataAccessResourceFailureException ("Database write failed"))
                .when(orderHistoryRepository)
                .save(argThat(h -> orderId.equals(h.getOrderId())));

        String inputTopic = env.getRequiredProperty("successful-events.topic.name");
        String outputTopic = env.getRequiredProperty("user.commands.topic.name");
        String dltTopic = env.getRequiredProperty("order.dlt.name");

        // Act
        sendMessage(inputTopic, orderId.toString(), event, messageId);

        ConsumerRecord<String, String> dltRecord = await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(dltTopic, orderId.toString()),
                        Objects::nonNull
                );

        // Assert
        verify(orderHistoryRepository, times(1)).save(argThat(h -> orderId.equals(h.getOrderId())));

        assertThat(dltRecord.key()).isEqualTo(orderId.toString());
        assertThat(new String(dltRecord.headers().lastHeader("message_id").value(), StandardCharsets.UTF_8))
                .isEqualTo(messageId.toString());

        PaymentChargedEvent dltEvent = mapper.readValue(dltRecord.value(), PaymentChargedEvent.class);
        assertThat(dltEvent.orderId()).isEqualTo(orderId);
        assertThat(dltEvent.username()).isEqualTo("user@test.com");

        assertThat(kafkaCollector.find(outputTopic, orderId.toString())).isNull();
        assertThat(eventRepository.existsById(messageId)).isFalse();
    }

    @Test
    void should_PublishToDltWithoutRetries_When_DataAccessExceptionOccursDuringUserBalanceDebited() {
        // Arrange
        UUID orderId = UUID.randomUUID();
        UUID messageId = UUID.randomUUID();
        UserBalanceDebitedEvent event = new UserBalanceDebitedEvent(orderId, UUID.randomUUID(), "user@test.com", BigDecimal.TEN);

        doThrow(new DataAccessResourceFailureException("Database write failed"))
                .when(orderHistoryRepository)
                .save(argThat(h -> orderId.equals(h.getOrderId())));

        String inputTopic = env.getRequiredProperty("successful-events.topic.name");
        String outputTopic = env.getRequiredProperty("order.commands.topic.name");
        String dltTopic = env.getRequiredProperty("order.dlt.name");

        // Act
        sendMessage(inputTopic, orderId.toString(), event, messageId);

        ConsumerRecord<String, String> dltRecord = await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(dltTopic, orderId.toString()),
                        Objects::nonNull
                );

        // Assert
        verify(orderHistoryRepository, times(1)).save(argThat(h -> orderId.equals(h.getOrderId())));

        assertThat(dltRecord.key()).isEqualTo(orderId.toString());
        assertThat(new String(dltRecord.headers().lastHeader("message_id").value(), StandardCharsets.UTF_8))
                .isEqualTo(messageId.toString());

        UserBalanceDebitedEvent dltEvent = mapper.readValue(dltRecord.value(), UserBalanceDebitedEvent.class);
        assertThat(dltEvent.orderId()).isEqualTo(orderId);
        assertThat(dltEvent.username()).isEqualTo("user@test.com");

        assertThat(kafkaCollector.find(outputTopic, orderId.toString())).isNull();
        assertThat(eventRepository.existsById(messageId)).isFalse();
    }

    @Test
    void should_PublishToDltWithoutRetries_When_DataAccessExceptionOccursDuringOrderCompleted() {
        // Arrange
        UUID orderId = UUID.randomUUID();
        UUID messageId = UUID.randomUUID();
        OrderCompletedEvent event = new OrderCompletedEvent(orderId, "user@test.com");

        doThrow(new DataAccessResourceFailureException ("Database write failed"))
                .when(orderHistoryRepository)
                .save(argThat(h -> orderId.equals(h.getOrderId())));

        String inputTopic = env.getRequiredProperty("successful-events.topic.name");
        String outputTopic = env.getRequiredProperty("email-notification.commands.topic.name");
        String dltTopic = env.getRequiredProperty("order.dlt.name");

        // Act
        sendMessage(inputTopic, orderId.toString(), event, messageId);

        ConsumerRecord<String, String> dltRecord = await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(dltTopic, orderId.toString()),
                        Objects::nonNull
                );

        // Assert
        verify(orderHistoryRepository, times(1)).save(argThat(h -> orderId.equals(h.getOrderId())));

        assertThat(dltRecord.key()).isEqualTo(orderId.toString());
        assertThat(new String(dltRecord.headers().lastHeader("message_id").value(), StandardCharsets.UTF_8))
                .isEqualTo(messageId.toString());

        OrderCompletedEvent dltEvent = mapper.readValue(dltRecord.value(), OrderCompletedEvent.class);
        assertThat(dltEvent.orderId()).isEqualTo(orderId);
        assertThat(dltEvent.username()).isEqualTo("user@test.com");

        assertThat(kafkaCollector.find(outputTopic, orderId.toString())).isNull();
        assertThat(eventRepository.existsById(messageId)).isFalse();
    }
}
