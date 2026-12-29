package by.pressf.paymentms.it.kafka.listener;

import by.pressf.core.dto.choreography.events.BalanceTopUpCompletedEvent;
import by.pressf.core.dto.choreography.events.UserBalanceCreditFailedEvent;
import by.pressf.core.dto.choreography.events.UserBalanceCreditedEvent;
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

public class RPaymentWUserEventsIT extends BaseIT {
    @BeforeEach
    void setUp() {
        reset(stripeService);
        kafkaCollector.clear();
        eventRepository.deleteAll();
        paymentRepository.deleteAll();
    }

    @Test
    void should_TopUpBalanceAndPublishEmailEvent_When_UserBalanceCreditedEventIsValid() throws Exception {
        // Arrange
        UUID userId = UUID.randomUUID();
        UUID messageId = UUID.randomUUID();
        String email = "dev@pressf.by";
        BigDecimal amount = new BigDecimal("300.00");

        UserBalanceCreditedEvent event = new UserBalanceCreditedEvent(userId, email, amount);
        when(stripeService.createTopUpPayment(any())).thenReturn("pi_topup_ok_555");

        // Act
        sendMessage(env.getRequiredProperty("r-payment-w-user.topic.name"),
                userId.toString(), event, messageId);

        String emailTopic = env.getRequiredProperty("r-email-w-payment.topic.name");
        String userErrorTopic = env.getRequiredProperty("r-user-w-payment.topic.name");
        String dltTopic = env.getRequiredProperty("payment.dlt.name");
        ConsumerRecord<String, String> record = await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(emailTopic, userId.toString()),
                        Objects::nonNull
                );

        // Assert
        verify(stripeService, times(1)).createTopUpPayment(any());

        assertThat(record.key()).isEqualTo(userId.toString());
        assertThat(record.value()).isNotNull();
        assertThat(record.headers().lastHeader("message_id")).isNotNull();
        assertThat(record.headers().lastHeader("__TypeId__")).isNotNull();
        assertThat(new String(record.headers().lastHeader("__TypeId__").value(), StandardCharsets.UTF_8))
                .isEqualTo(BalanceTopUpCompletedEvent.class.getName());

        BalanceTopUpCompletedEvent completedEvent =
                mapper.readValue(record.value(), BalanceTopUpCompletedEvent.class);
        assertThat(completedEvent.email()).isEqualTo(email);
        assertThat(completedEvent.subject()).isEqualTo("Balance Topped Up");
        assertThat(completedEvent.body()).contains(amount.toString());

        List<PaymentEntity> payments = paymentRepository.findAll();
        assertThat(payments).hasSize(1);
        PaymentEntity savedPayment = payments.getFirst();
        assertThat(savedPayment.getId().version()).isEqualTo(7);
        assertThat(savedPayment.getUserId()).isEqualTo(userId);
        assertThat(savedPayment.getOrderId()).isNull();
        assertThat(savedPayment.getStripeId()).isEqualTo("pi_topup_ok_555");
        assertThat(savedPayment.getAmount()).isEqualByComparingTo(amount);
        assertThat(savedPayment.getType()).isEqualTo(PaymentType.TOP_UP);

        assertThat(eventRepository.existsById(messageId)).isTrue();
        assertThat(kafkaCollector.find(userErrorTopic, userId.toString())).isNull();
        assertThat(kafkaCollector.find(dltTopic, userId.toString())).isNull();
    }

    @Test
    void should_IgnoreDuplicateMessage_When_SameUserBalanceCreditedEventSentTwice() throws Exception {
        // Arrange
        UUID userId = UUID.randomUUID();
        UUID messageId = UUID.randomUUID();
        UserBalanceCreditedEvent event = new UserBalanceCreditedEvent(
                userId,
                "dev@pressf.by",
                new BigDecimal("300.00")
        );
        when(stripeService.createTopUpPayment(any())).thenReturn("pi_topup_ok_555");

        String inputTopic = env.getRequiredProperty("r-payment-w-user.topic.name");
        String emailTopic = env.getRequiredProperty("r-email-w-payment.topic.name");
        String userErrorTopic = env.getRequiredProperty("r-user-w-payment.topic.name");
        String dltTopic = env.getRequiredProperty("payment.dlt.name");

        // Act
        sendMessage(inputTopic, userId.toString(), event, messageId);
        await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(emailTopic, userId.toString()),
                        Objects::nonNull
                );

        sendMessage(inputTopic, userId.toString(), event, messageId);

        // Assert
        await()
                .during(Duration.ofSeconds(3))
                .atMost(Duration.ofSeconds(4))
                .pollInterval(Duration.ofMillis(100))
                .untilAsserted(() -> {
                    assertThat(kafkaCollector.findAll(emailTopic, userId.toString())).hasSize(1);
                    assertThat(kafkaCollector.find(userErrorTopic, userId.toString())).isNull();
                    assertThat(kafkaCollector.find(dltTopic, userId.toString())).isNull();
                });

        verify(stripeService, times(1)).createTopUpPayment(any());
        assertThat(paymentRepository.count()).isEqualTo(1);
    }

    @Test
    void should_PublishToRUserWPaymentAndDltAfterRetries_When_TopUpFailsWithRetryableStatus() throws Exception {
        // Arrange
        UUID userId = UUID.randomUUID();
        UUID messageId = UUID.randomUUID();
        String email = "test@test.com";
        BigDecimal amount = new BigDecimal("50.00");

        UserBalanceCreditedEvent event = new UserBalanceCreditedEvent(userId, email, amount);

        StripeException stripeException = mock(StripeException.class);
        when(stripeException.getStatusCode()).thenReturn(404);
        when(stripeService.createTopUpPayment(any())).thenThrow(stripeException);

        String emailTopic = env.getRequiredProperty("r-email-w-payment.topic.name");
        String userErrorTopic = env.getRequiredProperty("r-user-w-payment.topic.name");
        String dltTopic = env.getRequiredProperty("payment.dlt.name");

        // Act
        sendMessage(env.getRequiredProperty("r-payment-w-user.topic.name"),
                userId.toString(), event, messageId);

        ConsumerRecord<String, String> errorRecord = await()
                .atMost(Duration.ofSeconds(12))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(userErrorTopic, userId.toString()),
                        Objects::nonNull
                );

        ConsumerRecord<String, String> dltRecord = await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(dltTopic, userId.toString()),
                        Objects::nonNull
                );

        // Assert
        verify(stripeService, times(3)).createTopUpPayment(any());

        assertThat(errorRecord.key()).isEqualTo(userId.toString());
        assertThat(errorRecord.value()).isNotNull();
        assertThat(errorRecord.headers().lastHeader("message_id")).isNotNull();

        UserBalanceCreditFailedEvent failedEvent =
                mapper.readValue(errorRecord.value(), UserBalanceCreditFailedEvent.class);
        assertThat(failedEvent.userId()).isEqualTo(userId);
        assertThat(failedEvent.email()).isEqualTo(email);
        assertThat(failedEvent.amount()).isEqualByComparingTo(amount);

        assertThat(dltRecord.key()).isEqualTo(userId.toString());
        assertThat(dltRecord.value()).isNotNull();
        assertThat(dltRecord.headers().lastHeader("message_id")).isNotNull();
        assertThat(new String(dltRecord.headers().lastHeader("message_id").value(), StandardCharsets.UTF_8))
                .isEqualTo(messageId.toString());

        UserBalanceCreditedEvent dltEvent =
                mapper.readValue(dltRecord.value(), UserBalanceCreditedEvent.class);
        assertThat(dltEvent.userId()).isEqualTo(userId);
        assertThat(dltEvent.email()).isEqualTo(email);
        assertThat(dltEvent.amount()).isEqualByComparingTo(amount);

        assertThat(kafkaCollector.find(emailTopic, userId.toString())).isNull();
        assertThat(paymentRepository.findAll()).isEmpty();
        assertThat(eventRepository.existsById(messageId)).isFalse();
    }

    @Test
    void should_PublishToRUserWPaymentAndDltWithoutRetries_When_TopUpFailsWithNotRetryableStatus() throws Exception {
        // Arrange
        UUID userId = UUID.randomUUID();
        UUID messageId = UUID.randomUUID();
        String email = "test@test.com";
        BigDecimal amount = new BigDecimal("50.00");

        UserBalanceCreditedEvent event = new UserBalanceCreditedEvent(userId, email, amount);

        StripeException stripeException = mock(StripeException.class);
        when(stripeException.getStatusCode()).thenReturn(500);
        when(stripeService.createTopUpPayment(any())).thenThrow(stripeException);

        String emailTopic = env.getRequiredProperty("r-email-w-payment.topic.name");
        String userErrorTopic = env.getRequiredProperty("r-user-w-payment.topic.name");
        String dltTopic = env.getRequiredProperty("payment.dlt.name");

        // Act
        sendMessage(env.getRequiredProperty("r-payment-w-user.topic.name"),
                userId.toString(), event, messageId);

        ConsumerRecord<String, String> errorRecord = await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(userErrorTopic, userId.toString()),
                        Objects::nonNull
                );

        ConsumerRecord<String, String> dltRecord = await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(dltTopic, userId.toString()),
                        Objects::nonNull
                );

        // Assert
        verify(stripeService, times(1)).createTopUpPayment(any());

        assertThat(errorRecord.key()).isEqualTo(userId.toString());
        assertThat(errorRecord.value()).isNotNull();
        assertThat(errorRecord.headers().lastHeader("message_id")).isNotNull();

        UserBalanceCreditFailedEvent failedEvent =
                mapper.readValue(errorRecord.value(), UserBalanceCreditFailedEvent.class);
        assertThat(failedEvent.userId()).isEqualTo(userId);
        assertThat(failedEvent.email()).isEqualTo(email);
        assertThat(failedEvent.amount()).isEqualByComparingTo(amount);

        assertThat(dltRecord.key()).isEqualTo(userId.toString());
        assertThat(dltRecord.headers().lastHeader("message_id")).isNotNull();
        assertThat(new String(dltRecord.headers().lastHeader("message_id").value(), StandardCharsets.UTF_8))
                .isEqualTo(messageId.toString());

        assertThat(kafkaCollector.find(emailTopic, userId.toString())).isNull();
        assertThat(paymentRepository.findAll()).isEmpty();
        assertThat(eventRepository.existsById(messageId)).isFalse();
    }
}
