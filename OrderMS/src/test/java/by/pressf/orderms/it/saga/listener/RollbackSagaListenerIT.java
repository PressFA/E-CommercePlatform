package by.pressf.orderms.it.saga.listener;

import by.pressf.core.dto.orchestration.commands.emailnotification.SendEmailOrderCommand;
import by.pressf.core.dto.orchestration.commands.order.RejectOrderCommand;
import by.pressf.core.dto.orchestration.commands.payment.RefundPaymentCommand;
import by.pressf.core.dto.orchestration.commands.product.CancelProductReservationCommand;
import by.pressf.core.dto.orchestration.events.order.OrderRejectedEvent;
import by.pressf.core.dto.orchestration.events.payment.PaymentRefundedEvent;
import by.pressf.core.dto.orchestration.events.product.ProductReservationCanceledEvent;
import by.pressf.core.dto.orchestration.events.user.UserBalanceDebitCanceledEvent;
import by.pressf.orderms.dao.entity.OrderEntity;
import by.pressf.orderms.dao.entity.OrderHistoryEntity;
import by.pressf.orderms.dao.entity.status.OrderHistoryStatus;
import by.pressf.orderms.dao.entity.status.OrderStatus;
import by.pressf.orderms.it.config.BaseIT;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.*;
import org.springframework.dao.DataAccessResourceFailureException;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.*;

public class RollbackSagaListenerIT extends BaseIT {
    @BeforeEach
    void setUp() {
        reset(orderRepository, orderHistoryRepository);
        kafkaCollector.clear();
        eventRepository.deleteAll();
        orderHistoryRepository.deleteAll();
        orderRepository.deleteAll();
    }

    @Test
    void should_PublishSendEmailCommandAndSaveHistory_When_OrderRejectedEventIsValid() {
        // Arrange
        UUID orderId = UUID.randomUUID();
        UUID messageId = UUID.randomUUID();
        OrderRejectedEvent event = new OrderRejectedEvent(orderId, "user@test.com");

        String inputTopic = env.getRequiredProperty("compensating-events.topic.name");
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
        assertThat(record.value()).contains("user@test.com", "Couldn't place an order!", orderId.toString());

        List<OrderHistoryEntity> history = orderHistoryRepository.findAll().stream()
                .filter(h -> orderId.equals(h.getOrderId()))
                .toList();
        assertThat(history).hasSize(2);
        assertThat(history).allSatisfy(h -> assertThat(h.getStatus()).isEqualTo(OrderHistoryStatus.SUCCESS));
        assertThat(history)
                .extracting(OrderHistoryEntity::getReason)
                .containsExactlyInAnyOrder(
                        "OrderMS: the order status has been successfully changed to REJECTED",
                        "OrderSaga: saga has completed its work"
                );

        assertThat(eventRepository.existsById(messageId)).isTrue();
        assertThat(kafkaCollector.find(dltTopic, orderId.toString())).isNull();
    }

    @Test
    void should_PublishRejectOrderCommandAndSaveHistory_When_ProductReservationCanceledEventIsValid() {
        // Arrange
        OrderEntity order = orderRepository.save(OrderEntity.builder()
                .userId(UUID.randomUUID())
                .productId(UUID.randomUUID())
                .quantity(5)
                .status(OrderStatus.CREATED)
                .build());

        UUID orderId = order.getId();
        UUID messageId = UUID.randomUUID();
        ProductReservationCanceledEvent event = new ProductReservationCanceledEvent(orderId, "user@test.com");

        String inputTopic = env.getRequiredProperty("compensating-events.topic.name");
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
                .isEqualTo(RejectOrderCommand.class.getName());

        RejectOrderCommand command = mapper.readValue(record.value(), RejectOrderCommand.class);
        assertThat(command.orderId()).isEqualTo(orderId);
        assertThat(command.username()).isEqualTo("user@test.com");

        List<OrderHistoryEntity> history = orderHistoryRepository.findAll().stream()
                .filter(h -> orderId.equals(h.getOrderId()))
                .toList();
        assertThat(history).anySatisfy(h -> {
            assertThat(h.getStatus()).isEqualTo(OrderHistoryStatus.SUCCESS);
            assertThat(h.getReason())
                    .isEqualTo("ProductMS: reservation has been successfully lifted from the product");
        });

        assertThat(eventRepository.existsById(messageId)).isTrue();
        assertThat(kafkaCollector.find(dltTopic, orderId.toString())).isNull();
    }

    @Test
    void should_PublishCancelProductReservationCommandAndSaveHistory_When_PaymentRefundedEventIsValid() {
        // Arrange
        UUID orderId = UUID.randomUUID();
        UUID messageId = UUID.randomUUID();
        PaymentRefundedEvent event = new PaymentRefundedEvent(orderId, "user@test.com");

        String inputTopic = env.getRequiredProperty("compensating-events.topic.name");
        String outputTopic = env.getRequiredProperty("product.commands.topic.name");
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
                .isEqualTo(CancelProductReservationCommand.class.getName());

        CancelProductReservationCommand command =
                mapper.readValue(record.value(), CancelProductReservationCommand.class);
        assertThat(command.orderId()).isEqualTo(orderId);
        assertThat(command.username()).isEqualTo("user@test.com");

        List<OrderHistoryEntity> history = orderHistoryRepository.findAll().stream()
                .filter(h -> orderId.equals(h.getOrderId()))
                .toList();
        assertThat(history).hasSize(1);
        assertThat(history.getFirst().getStatus()).isEqualTo(OrderHistoryStatus.SUCCESS);
        assertThat(history.getFirst().getReason())
                .isEqualTo("PaymentMS: money has been successfully refunded from the payment");

        assertThat(eventRepository.existsById(messageId)).isTrue();
        assertThat(kafkaCollector.find(dltTopic, orderId.toString())).isNull();
    }

    @Test
    void should_IgnoreDuplicateMessage_When_SamePaymentRefundedEventSentTwice() {
        // Arrange
        UUID orderId = UUID.randomUUID();
        UUID messageId = UUID.randomUUID();
        PaymentRefundedEvent event = new PaymentRefundedEvent(orderId, "user@test.com");

        String inputTopic = env.getRequiredProperty("compensating-events.topic.name");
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
    void should_PublishRefundPaymentCommandAndSaveHistory_When_UserBalanceDebitCanceledEventIsValid() {
        // Arrange
        UUID orderId = UUID.randomUUID();
        UUID messageId = UUID.randomUUID();
        UserBalanceDebitCanceledEvent event = new UserBalanceDebitCanceledEvent(orderId, "user@test.com");

        String inputTopic = env.getRequiredProperty("compensating-events.topic.name");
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
                .isEqualTo(RefundPaymentCommand.class.getName());

        RefundPaymentCommand command = mapper.readValue(record.value(), RefundPaymentCommand.class);
        assertThat(command.orderId()).isEqualTo(orderId);
        assertThat(command.username()).isEqualTo("user@test.com");

        List<OrderHistoryEntity> history = orderHistoryRepository.findAll().stream()
                .filter(h -> orderId.equals(h.getOrderId()))
                .toList();
        assertThat(history).hasSize(1);
        assertThat(history.getFirst().getStatus()).isEqualTo(OrderHistoryStatus.SUCCESS);
        assertThat(history.getFirst().getReason())
                .isEqualTo("UserMS: the money was successfully refunded to the user");

        assertThat(eventRepository.existsById(messageId)).isTrue();
        assertThat(kafkaCollector.find(dltTopic, orderId.toString())).isNull();
    }

    @Test
    void should_PublishToDltWithoutRetries_When_DataAccessExceptionOccursDuringOrderRejected() {
        // Arrange
        UUID orderId = UUID.randomUUID();
        UUID messageId = UUID.randomUUID();
        OrderRejectedEvent event = new OrderRejectedEvent(orderId, "user@test.com");

        doThrow(new DataAccessResourceFailureException("Database rollback log failed"))
                .when(orderHistoryRepository)
                .save(argThat(h -> orderId.equals(h.getOrderId())));

        String inputTopic = env.getRequiredProperty("compensating-events.topic.name");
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

        OrderRejectedEvent dltEvent = mapper.readValue(dltRecord.value(), OrderRejectedEvent.class);
        assertThat(dltEvent.orderId()).isEqualTo(orderId);
        assertThat(dltEvent.username()).isEqualTo("user@test.com");

        assertThat(kafkaCollector.find(outputTopic, orderId.toString())).isNull();
        assertThat(eventRepository.existsById(messageId)).isFalse();
    }

    @Test
    void should_PublishToDltWithoutRetries_When_DataAccessExceptionOccursDuringProductReservationCanceled() {
        // Arrange
        UUID orderId = UUID.randomUUID();
        UUID messageId = UUID.randomUUID();
        ProductReservationCanceledEvent event = new ProductReservationCanceledEvent(orderId, "user@test.com");

        doThrow(new DataAccessResourceFailureException("Database rollback log failed"))
                .when(orderHistoryRepository)
                .save(argThat(h -> orderId.equals(h.getOrderId())));

        String inputTopic = env.getRequiredProperty("compensating-events.topic.name");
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

        ProductReservationCanceledEvent dltEvent =
                mapper.readValue(dltRecord.value(), ProductReservationCanceledEvent.class);
        assertThat(dltEvent.orderId()).isEqualTo(orderId);
        assertThat(dltEvent.username()).isEqualTo("user@test.com");

        assertThat(kafkaCollector.find(outputTopic, orderId.toString())).isNull();
        assertThat(eventRepository.existsById(messageId)).isFalse();
    }

    @Test
    void should_PublishToDltWithoutRetries_When_DataAccessExceptionOccursDuringPaymentRefunded() {
        // Arrange
        UUID orderId = UUID.randomUUID();
        UUID messageId = UUID.randomUUID();
        PaymentRefundedEvent event = new PaymentRefundedEvent(orderId, "user@test.com");

        doThrow(new DataAccessResourceFailureException("Database rollback log failed"))
                .when(orderHistoryRepository)
                .save(argThat(h -> orderId.equals(h.getOrderId())));

        String inputTopic = env.getRequiredProperty("compensating-events.topic.name");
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

        PaymentRefundedEvent dltEvent = mapper.readValue(dltRecord.value(), PaymentRefundedEvent.class);
        assertThat(dltEvent.orderId()).isEqualTo(orderId);
        assertThat(dltEvent.username()).isEqualTo("user@test.com");

        assertThat(kafkaCollector.find(outputTopic, orderId.toString())).isNull();
        assertThat(eventRepository.existsById(messageId)).isFalse();
    }

    @Test
    void should_PublishToDltWithoutRetries_When_DataAccessExceptionOccursDuringUserBalanceDebitCanceled() {
        // Arrange
        UUID orderId = UUID.randomUUID();
        UUID messageId = UUID.randomUUID();
        UserBalanceDebitCanceledEvent event = new UserBalanceDebitCanceledEvent(orderId, "user@test.com");

        doThrow(new DataAccessResourceFailureException("Database rollback log failed"))
                .when(orderHistoryRepository)
                .save(argThat(h -> orderId.equals(h.getOrderId())));

        String inputTopic = env.getRequiredProperty("compensating-events.topic.name");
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

        UserBalanceDebitCanceledEvent dltEvent =
                mapper.readValue(dltRecord.value(), UserBalanceDebitCanceledEvent.class);
        assertThat(dltEvent.orderId()).isEqualTo(orderId);
        assertThat(dltEvent.username()).isEqualTo("user@test.com");

        assertThat(kafkaCollector.find(outputTopic, orderId.toString())).isNull();
        assertThat(eventRepository.existsById(messageId)).isFalse();
    }
}
