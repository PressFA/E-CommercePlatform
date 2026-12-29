package by.pressf.paymentms.it.kafka.listener;

import by.pressf.core.dto.orchestration.commands.payment.ChargePaymentCommand;
import by.pressf.core.dto.orchestration.commands.payment.RefundPaymentCommand;
import by.pressf.core.dto.orchestration.events.payment.PaymentChargeFailedEvent;
import by.pressf.core.dto.orchestration.events.payment.PaymentChargedEvent;
import by.pressf.core.dto.orchestration.events.payment.PaymentRefundFailedEvent;
import by.pressf.core.dto.orchestration.events.payment.PaymentRefundedEvent;
import by.pressf.paymentms.dao.entity.PaymentEntity;
import by.pressf.paymentms.dao.entity.type.PaymentType;
import by.pressf.paymentms.it.config.BaseIT;
import com.stripe.exception.StripeException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.*;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

public class PaymentCommandsIT extends BaseIT {
    @BeforeEach
    void setUp() {
        reset(stripeService);
        kafkaCollector.clear();
        eventRepository.deleteAll();
        paymentRepository.deleteAll();
    }

    @Test
    void should_ChargePaymentAndPublishSuccessfulEvent_When_ChargePaymentCommandIsValid() throws Exception {
        // Arrange
        UUID orderId = UUID.randomUUID();
        UUID userId = UUID.randomUUID();
        UUID messageId = UUID.randomUUID();
        BigDecimal amount = new BigDecimal("150.00");

        ChargePaymentCommand command = new ChargePaymentCommand(
                orderId,
                userId,
                "john_doe",
                amount
        );
        when(stripeService.createPayment(any())).thenReturn("pi_stripe_ok_123");

        // Act
        sendMessage(env.getRequiredProperty("payment.commands.topic.name"),
                command.orderId().toString(), command, messageId);

        String successTopic = env.getRequiredProperty("successful-events.topic.name");
        String dltTopic = env.getRequiredProperty("payment.dlt.name");
        ConsumerRecord<String, String> record = await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(successTopic, command.orderId().toString()),
                        Objects::nonNull
                );

        // Assert
        verify(stripeService, times(1)).createPayment(any());

        assertThat(record.key()).isEqualTo(command.orderId().toString());
        assertThat(record.value()).isNotNull();
        assertThat(record.headers().lastHeader("message_id")).isNotNull();
        assertThat(record.headers().lastHeader("__TypeId__")).isNotNull();
        assertThat(new String(record.headers().lastHeader("__TypeId__").value(), StandardCharsets.UTF_8))
                .isEqualTo(PaymentChargedEvent.class.getName());

        PaymentChargedEvent event = mapper.readValue(record.value(), PaymentChargedEvent.class);
        assertThat(event.orderId()).isEqualTo(orderId);
        assertThat(event.userId()).isEqualTo(userId);
        assertThat(event.username()).isEqualTo("john_doe");
        assertThat(event.amount()).isEqualByComparingTo(amount);

        PaymentEntity savedPayment = paymentRepository.findByOrderId(orderId)
                .orElseThrow(() -> new AssertionError("Платёж не найден в БД"));
        assertThat(savedPayment.getId().version()).isEqualTo(7);
        assertThat(savedPayment.getUserId()).isEqualTo(userId);
        assertThat(savedPayment.getOrderId()).isEqualTo(orderId);
        assertThat(savedPayment.getStripeId()).isEqualTo("pi_stripe_ok_123");
        assertThat(savedPayment.getAmount()).isEqualByComparingTo(amount);
        assertThat(savedPayment.getType()).isEqualTo(PaymentType.PAYMENT);

        assertThat(eventRepository.existsById(messageId)).isTrue();
        assertThat(kafkaCollector.find(dltTopic, command.orderId().toString())).isNull();
    }

    @Test
    void should_IgnoreDuplicateMessage_When_SameChargeCommandSentTwice() throws Exception {
        // Arrange
        UUID orderId = UUID.randomUUID();
        UUID messageId = UUID.randomUUID();
        ChargePaymentCommand command = new ChargePaymentCommand(
                orderId,
                UUID.randomUUID(),
                "john_doe",
                new BigDecimal("150.00")
        );
        when(stripeService.createPayment(any())).thenReturn("pi_stripe_ok_123");

        String commandsTopic = env.getRequiredProperty("payment.commands.topic.name");
        String successTopic = env.getRequiredProperty("successful-events.topic.name");
        String errorsTopic = env.getRequiredProperty("errors-successful-events.topic.name");
        String dltTopic = env.getRequiredProperty("payment.dlt.name");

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

        verify(stripeService, times(1)).createPayment(any());
        assertThat(paymentRepository.count()).isEqualTo(1);
    }

    @Test
    void should_PublishToErrorsSuccessfulAndDltAfterRetries_When_ChargeFailsWithRetryableStatus() throws Exception {
        // Arrange
        UUID orderId = UUID.randomUUID();
        UUID messageId = UUID.randomUUID();
        ChargePaymentCommand command = new ChargePaymentCommand(
                orderId,
                UUID.randomUUID(),
                "john_doe",
                new BigDecimal("50.00")
        );

        StripeException stripeException = mock(StripeException.class);
        when(stripeException.getStatusCode()).thenReturn(402);
        when(stripeService.createPayment(any())).thenThrow(stripeException);

        String errorsTopic = env.getRequiredProperty("errors-successful-events.topic.name");
        String dltTopic = env.getRequiredProperty("payment.dlt.name");

        // Act
        sendMessage(env.getRequiredProperty("payment.commands.topic.name"),
                command.orderId().toString(), command, messageId);

        ConsumerRecord<String, String> errorRecord = await()
                .atMost(Duration.ofSeconds(12))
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
        verify(stripeService, times(3)).createPayment(any());

        assertThat(errorRecord.key()).isEqualTo(orderId.toString());
        assertThat(errorRecord.value()).isNotNull();
        assertThat(errorRecord.headers().lastHeader("message_id")).isNotNull();

        PaymentChargeFailedEvent failedEvent = mapper.readValue(errorRecord.value(), PaymentChargeFailedEvent.class);
        assertThat(failedEvent.orderId()).isEqualTo(orderId);
        assertThat(failedEvent.username()).isEqualTo("john_doe");

        assertThat(dltRecord.key()).isEqualTo(orderId.toString());
        assertThat(dltRecord.value()).isNotNull();
        assertThat(dltRecord.headers().lastHeader("message_id")).isNotNull();
        assertThat(new String(dltRecord.headers().lastHeader("message_id").value(), StandardCharsets.UTF_8))
                .isEqualTo(messageId.toString());

        ChargePaymentCommand dltCommand = mapper.readValue(dltRecord.value(), ChargePaymentCommand.class);
        assertThat(dltCommand.orderId()).isEqualTo(orderId);
        assertThat(dltCommand.amount()).isEqualByComparingTo(command.amount());

        assertThat(paymentRepository.findAll()).isEmpty();
        assertThat(eventRepository.existsById(messageId)).isFalse();
    }

    @Test
    void should_PublishToErrorsSuccessfulAndDltWithoutRetries_When_ChargeFailsWithNotRetryableStatus() throws Exception {
        // Arrange
        UUID orderId = UUID.randomUUID();
        UUID messageId = UUID.randomUUID();
        ChargePaymentCommand command = new ChargePaymentCommand(
                orderId,
                UUID.randomUUID(),
                "john_doe",
                new BigDecimal("50.00")
        );

        StripeException stripeException = mock(StripeException.class);
        when(stripeException.getStatusCode()).thenReturn(500);
        when(stripeService.createPayment(any())).thenThrow(stripeException);

        String errorsTopic = env.getRequiredProperty("errors-successful-events.topic.name");
        String dltTopic = env.getRequiredProperty("payment.dlt.name");

        // Act
        sendMessage(env.getRequiredProperty("payment.commands.topic.name"),
                command.orderId().toString(), command, messageId);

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
        verify(stripeService, times(1)).createPayment(any());

        assertThat(errorRecord.key()).isEqualTo(orderId.toString());
        assertThat(errorRecord.value()).isNotNull();
        assertThat(errorRecord.headers().lastHeader("message_id")).isNotNull();

        PaymentChargeFailedEvent failedEvent = mapper.readValue(errorRecord.value(), PaymentChargeFailedEvent.class);
        assertThat(failedEvent.orderId()).isEqualTo(orderId);
        assertThat(failedEvent.username()).isEqualTo("john_doe");

        assertThat(dltRecord.key()).isEqualTo(orderId.toString());
        assertThat(dltRecord.headers().lastHeader("message_id")).isNotNull();
        assertThat(new String(dltRecord.headers().lastHeader("message_id").value(), StandardCharsets.UTF_8))
                .isEqualTo(messageId.toString());

        assertThat(paymentRepository.findAll()).isEmpty();
        assertThat(eventRepository.existsById(messageId)).isFalse();
    }

    @Test
    void should_RefundPaymentAndPublishCompensatingEvent_When_RefundPaymentCommandIsValid() throws Exception {
        // Arrange
        UUID orderId = UUID.randomUUID();
        UUID userId = UUID.randomUUID();
        BigDecimal amount = new BigDecimal("100.00");

        paymentRepository.save(PaymentEntity.builder()
                .userId(userId)
                .orderId(orderId)
                .stripeId("pi_stripe_123")
                .amount(amount)
                .type(PaymentType.PAYMENT)
                .build());

        UUID messageId = UUID.randomUUID();
        RefundPaymentCommand command = new RefundPaymentCommand(orderId, "john_doe");
        when(stripeService.createRefundPayment(any())).thenReturn("re_stripe_ok_123");

        // Act
        sendMessage(env.getRequiredProperty("payment.commands.topic.name"),
                command.orderId().toString(), command, messageId);

        String compensatingTopic = env.getRequiredProperty("compensating-events.topic.name");
        String dltTopic = env.getRequiredProperty("payment.dlt.name");
        ConsumerRecord<String, String> record = await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(compensatingTopic, command.orderId().toString()),
                        Objects::nonNull
                );

        // Assert
        verify(stripeService, times(1)).createRefundPayment(any());

        assertThat(record.key()).isEqualTo(orderId.toString());
        assertThat(record.value()).isNotNull();
        assertThat(record.headers().lastHeader("message_id")).isNotNull();
        assertThat(record.headers().lastHeader("__TypeId__")).isNotNull();
        assertThat(new String(record.headers().lastHeader("__TypeId__").value(), StandardCharsets.UTF_8))
                .isEqualTo(PaymentRefundedEvent.class.getName());

        PaymentRefundedEvent event = mapper.readValue(record.value(), PaymentRefundedEvent.class);
        assertThat(event.orderId()).isEqualTo(orderId);
        assertThat(event.username()).isEqualTo("john_doe");

        List<PaymentEntity> payments = paymentRepository.findAll();
        assertThat(payments).hasSize(2);
        assertThat(payments).anySatisfy(p -> {
            assertThat(p.getType()).isEqualTo(PaymentType.REFUND);
            assertThat(p.getStripeId()).isEqualTo("re_stripe_ok_123");
            assertThat(p.getUserId()).isEqualTo(userId);
            assertThat(p.getOrderId()).isEqualTo(orderId);
            assertThat(p.getAmount()).isEqualByComparingTo(amount);
        });

        assertThat(eventRepository.existsById(messageId)).isTrue();
        assertThat(kafkaCollector.find(dltTopic, command.orderId().toString())).isNull();
    }

    @Test
    void should_IgnoreDuplicateMessage_When_SameRefundCommandSentTwice() throws Exception {
        // Arrange
        UUID orderId = UUID.randomUUID();
        paymentRepository.save(PaymentEntity.builder()
                .userId(UUID.randomUUID())
                .orderId(orderId)
                .stripeId("pi_stripe_123")
                .amount(new BigDecimal("100.00"))
                .type(PaymentType.PAYMENT)
                .build());

        UUID messageId = UUID.randomUUID();
        RefundPaymentCommand command = new RefundPaymentCommand(orderId, "john_doe");
        when(stripeService.createRefundPayment(any())).thenReturn("re_stripe_ok_123");

        String commandsTopic = env.getRequiredProperty("payment.commands.topic.name");
        String compensatingTopic = env.getRequiredProperty("compensating-events.topic.name");
        String errorsTopic = env.getRequiredProperty("errors-compensating-events.topic.name");
        String dltTopic = env.getRequiredProperty("payment.dlt.name");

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

        verify(stripeService, times(1)).createRefundPayment(any());
        assertThat(paymentRepository.count()).isEqualTo(2);
    }

    @Test
    void should_PublishToErrorsCompensatingAndDltWithoutRetries_When_PaymentNotFoundDuringRefund() {
        // Arrange
        UUID orderId = UUID.randomUUID();
        UUID messageId = UUID.randomUUID();
        RefundPaymentCommand command = new RefundPaymentCommand(orderId, "john_doe");

        String errorsTopic = env.getRequiredProperty("errors-compensating-events.topic.name");
        String dltTopic = env.getRequiredProperty("payment.dlt.name");

        // Act
        sendMessage(env.getRequiredProperty("payment.commands.topic.name"),
                command.orderId().toString(), command, messageId);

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
        verifyNoInteractions(stripeService);

        assertThat(errorRecord.key()).isEqualTo(orderId.toString());
        assertThat(errorRecord.value()).isNotNull();
        assertThat(errorRecord.headers().lastHeader("message_id")).isNotNull();

        PaymentRefundFailedEvent failedEvent = mapper.readValue(errorRecord.value(), PaymentRefundFailedEvent.class);
        assertThat(failedEvent.orderId()).isEqualTo(orderId);
        assertThat(failedEvent.username()).isEqualTo("john_doe");

        assertThat(dltRecord.key()).isEqualTo(orderId.toString());
        assertThat(dltRecord.value()).isNotNull();
        assertThat(dltRecord.headers().lastHeader("message_id")).isNotNull();
        assertThat(new String(dltRecord.headers().lastHeader("message_id").value(), StandardCharsets.UTF_8))
                .isEqualTo(messageId.toString());

        RefundPaymentCommand dltCommand = mapper.readValue(dltRecord.value(), RefundPaymentCommand.class);
        assertThat(dltCommand.orderId()).isEqualTo(orderId);
        assertThat(dltCommand.username()).isEqualTo("john_doe");

        assertThat(eventRepository.existsById(messageId)).isFalse();
    }

    @Test
    void should_PublishToErrorsCompensatingAndDltAfterRetries_When_RefundFailsWithRetryableStatus() throws Exception {
        // Arrange
        UUID orderId = UUID.randomUUID();
        paymentRepository.save(PaymentEntity.builder()
                .userId(UUID.randomUUID())
                .orderId(orderId)
                .stripeId("pi_stripe_123")
                .amount(new BigDecimal("100.00"))
                .type(PaymentType.PAYMENT)
                .build());

        UUID messageId = UUID.randomUUID();
        RefundPaymentCommand command = new RefundPaymentCommand(orderId, "john_doe");

        StripeException stripeException = mock(StripeException.class);
        when(stripeException.getStatusCode()).thenReturn(403);
        when(stripeService.createRefundPayment(any())).thenThrow(stripeException);

        String errorsTopic = env.getRequiredProperty("errors-compensating-events.topic.name");
        String dltTopic = env.getRequiredProperty("payment.dlt.name");

        // Act
        sendMessage(env.getRequiredProperty("payment.commands.topic.name"),
                command.orderId().toString(), command, messageId);

        ConsumerRecord<String, String> errorRecord = await()
                .atMost(Duration.ofSeconds(12))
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
        verify(stripeService, times(3)).createRefundPayment(any());

        assertThat(errorRecord.key()).isEqualTo(orderId.toString());
        assertThat(errorRecord.value()).isNotNull();
        assertThat(errorRecord.headers().lastHeader("message_id")).isNotNull();

        PaymentRefundFailedEvent failedEvent = mapper.readValue(errorRecord.value(), PaymentRefundFailedEvent.class);
        assertThat(failedEvent.orderId()).isEqualTo(orderId);
        assertThat(failedEvent.username()).isEqualTo("john_doe");

        assertThat(dltRecord.key()).isEqualTo(orderId.toString());
        assertThat(dltRecord.headers().lastHeader("message_id")).isNotNull();
        assertThat(new String(dltRecord.headers().lastHeader("message_id").value(), StandardCharsets.UTF_8))
                .isEqualTo(messageId.toString());

        assertThat(paymentRepository.count()).isEqualTo(1);
        assertThat(eventRepository.existsById(messageId)).isFalse();
    }

    @Test
    void should_PublishToErrorsCompensatingAndDltWithoutRetries_When_RefundFailsWithNotRetryableStatus() throws Exception {
        // Arrange
        UUID orderId = UUID.randomUUID();
        paymentRepository.save(PaymentEntity.builder()
                .userId(UUID.randomUUID())
                .orderId(orderId)
                .stripeId("pi_stripe_123")
                .amount(new BigDecimal("100.00"))
                .type(PaymentType.PAYMENT)
                .build());

        UUID messageId = UUID.randomUUID();
        RefundPaymentCommand command = new RefundPaymentCommand(orderId, "john_doe");

        StripeException stripeException = mock(StripeException.class);
        when(stripeException.getStatusCode()).thenReturn(0);
        when(stripeService.createRefundPayment(any())).thenThrow(stripeException);

        String errorsTopic = env.getRequiredProperty("errors-compensating-events.topic.name");
        String dltTopic = env.getRequiredProperty("payment.dlt.name");

        // Act
        sendMessage(env.getRequiredProperty("payment.commands.topic.name"),
                command.orderId().toString(), command, messageId);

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
        verify(stripeService, times(1)).createRefundPayment(any());

        assertThat(errorRecord.key()).isEqualTo(orderId.toString());
        assertThat(errorRecord.value()).isNotNull();
        assertThat(errorRecord.headers().lastHeader("message_id")).isNotNull();

        PaymentRefundFailedEvent failedEvent = mapper.readValue(errorRecord.value(), PaymentRefundFailedEvent.class);
        assertThat(failedEvent.orderId()).isEqualTo(orderId);
        assertThat(failedEvent.username()).isEqualTo("john_doe");

        assertThat(dltRecord.key()).isEqualTo(orderId.toString());
        assertThat(dltRecord.headers().lastHeader("message_id")).isNotNull();
        assertThat(new String(dltRecord.headers().lastHeader("message_id").value(), StandardCharsets.UTF_8))
                .isEqualTo(messageId.toString());

        assertThat(paymentRepository.count()).isEqualTo(1);
        assertThat(eventRepository.existsById(messageId)).isFalse();
    }
}
