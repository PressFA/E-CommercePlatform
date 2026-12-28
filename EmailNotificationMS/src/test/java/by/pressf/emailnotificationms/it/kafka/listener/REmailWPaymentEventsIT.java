package by.pressf.emailnotificationms.it.kafka.listener;

import by.pressf.core.dto.choreography.events.BalanceTopUpCompletedEvent;
import by.pressf.emailnotificationms.it.config.BaseIT;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.*;
import org.mockito.ArgumentCaptor;
import org.springframework.mail.MailAuthenticationException;
import org.springframework.mail.MailSendException;
import org.springframework.mail.SimpleMailMessage;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Objects;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

public class REmailWPaymentEventsIT extends BaseIT {
    @BeforeEach
    void setUp() {
        reset(mailSender);
        kafkaCollector.clear();
        eventRepository.deleteAll();
    }

    @Test
    void should_SendEmailAndNotPublishToDlt_When_EventIsValid() {
        // Arrange
        String messageKey = UUID.randomUUID().toString();
        UUID messageId = UUID.randomUUID();
        BalanceTopUpCompletedEvent event = new BalanceTopUpCompletedEvent(
                "payment@mail.com",
                "Success Subject",
                "Your balance was topped up successfully"
        );

        String inputTopic = env.getRequiredProperty("r-email-w-payment.topic.name");
        String dltTopic = env.getRequiredProperty("email-notification.dlt.name");

        // Act
        sendMessage(inputTopic, messageKey, event, messageId);

        await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(() -> eventRepository.existsById(messageId));

        // Assert
        ArgumentCaptor<SimpleMailMessage> messageCaptor = ArgumentCaptor.forClass(SimpleMailMessage.class);
        verify(mailSender, times(1)).send(messageCaptor.capture());

        SimpleMailMessage sentMessage = messageCaptor.getValue();
        assertThat(sentMessage.getTo()).containsExactly(event.email());
        assertThat(sentMessage.getSubject()).isEqualTo(event.subject());
        assertThat(sentMessage.getText()).isEqualTo(event.body());

        assertThat(kafkaCollector.find(dltTopic, messageKey)).isNull();
    }

    @Test
    void should_IgnoreDuplicateMessage_When_SameEventSentTwice() {
        // Arrange
        String messageKey = UUID.randomUUID().toString();
        UUID messageId = UUID.randomUUID();
        BalanceTopUpCompletedEvent event = new BalanceTopUpCompletedEvent(
                "payment@mail.com",
                "Success Subject",
                "Your balance was topped up successfully"
        );

        String inputTopic = env.getRequiredProperty("r-email-w-payment.topic.name");
        String dltTopic = env.getRequiredProperty("email-notification.dlt.name");

        // Act
        sendMessage(inputTopic, messageKey, event, messageId);
        await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(() -> eventRepository.existsById(messageId));

        sendMessage(inputTopic, messageKey, event, messageId);

        // Assert
        await()
                .during(Duration.ofSeconds(3))
                .atMost(Duration.ofSeconds(4))
                .pollInterval(Duration.ofMillis(100))
                .untilAsserted(() -> {
                    verify(mailSender, times(1)).send(any(SimpleMailMessage.class));
                    assertThat(kafkaCollector.find(dltTopic, messageKey)).isNull();
                });
    }

    @Test
    void should_PublishToDltAfterRetries_When_MailSenderThrowsMailSendException() {
        // Arrange
        String messageKey = UUID.randomUUID().toString();
        UUID messageId = UUID.randomUUID();
        BalanceTopUpCompletedEvent event = new BalanceTopUpCompletedEvent(
                "payment@mail.com",
                "Success Subject",
                "Your balance was topped up successfully"
        );

        doThrow(new MailSendException("SMTP connection timeout"))
                .when(mailSender).send(any(SimpleMailMessage.class));

        String inputTopic = env.getRequiredProperty("r-email-w-payment.topic.name");
        String dltTopic = env.getRequiredProperty("email-notification.dlt.name");

        // Act
        sendMessage(inputTopic, messageKey, event, messageId);

        ConsumerRecord<String, String> dltRecord = await()
                .atMost(Duration.ofSeconds(12))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(dltTopic, messageKey),
                        Objects::nonNull
                );

        // Assert
        verify(mailSender, times(3)).send(any(SimpleMailMessage.class));

        assertThat(dltRecord.key()).isEqualTo(messageKey);
        assertThat(dltRecord.value()).isNotNull();
        assertThat(dltRecord.headers().lastHeader("message_id")).isNotNull();
        assertThat(new String(dltRecord.headers().lastHeader("message_id").value(), StandardCharsets.UTF_8))
                .isEqualTo(messageId.toString());

        BalanceTopUpCompletedEvent receivedEvent =
                mapper.readValue(dltRecord.value(), BalanceTopUpCompletedEvent.class);
        assertThat(receivedEvent).isEqualTo(event);

        assertThat(eventRepository.existsById(messageId)).isFalse();
    }

    @Test
    void should_PublishToDltWithoutRetries_When_MailSenderThrowsMailAuthenticationException() {
        // Arrange
        String messageKey = UUID.randomUUID().toString();
        UUID messageId = UUID.randomUUID();
        BalanceTopUpCompletedEvent event = new BalanceTopUpCompletedEvent(
                "payment@mail.com",
                "Success Subject",
                "Your balance was topped up successfully"
        );

        doThrow(new MailAuthenticationException("Bad credentials"))
                .when(mailSender).send(any(SimpleMailMessage.class));

        String inputTopic = env.getRequiredProperty("r-email-w-payment.topic.name");
        String dltTopic = env.getRequiredProperty("email-notification.dlt.name");

        // Act
        sendMessage(inputTopic, messageKey, event, messageId);

        ConsumerRecord<String, String> dltRecord = await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(dltTopic, messageKey),
                        Objects::nonNull
                );

        // Assert
        verify(mailSender, times(1)).send(any(SimpleMailMessage.class));

        assertThat(dltRecord.key()).isEqualTo(messageKey);
        assertThat(dltRecord.value()).isNotNull();
        assertThat(dltRecord.headers().lastHeader("message_id")).isNotNull();
        assertThat(new String(dltRecord.headers().lastHeader("message_id").value(), StandardCharsets.UTF_8))
                .isEqualTo(messageId.toString());

        BalanceTopUpCompletedEvent receivedEvent =
                mapper.readValue(dltRecord.value(), BalanceTopUpCompletedEvent.class);
        assertThat(receivedEvent).isEqualTo(event);

        assertThat(eventRepository.existsById(messageId)).isFalse();
    }
}
