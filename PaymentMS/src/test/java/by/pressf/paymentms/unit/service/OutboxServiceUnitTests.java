package by.pressf.paymentms.unit.service;

import by.pressf.core.dto.choreography.events.BalanceTopUpCompletedEvent;
import by.pressf.core.dto.orchestration.events.payment.PaymentChargedEvent;
import by.pressf.core.dto.orchestration.events.payment.PaymentRefundedEvent;
import by.pressf.paymentms.dao.entity.OutboxEntity;
import by.pressf.paymentms.dao.repository.OutboxRepository;
import by.pressf.paymentms.service.OutboxService;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.core.env.Environment;
import tools.jackson.databind.ObjectMapper;

import java.math.BigDecimal;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
public class OutboxServiceUnitTests {
    private static final String R_EMAIL_W_PAYMENT_TOPIC = "r-email-w-payment-events";
    private static final String SUCCESSFUL_EVENTS_TOPIC = "successful-events";
    private static final String COMPENSATING_EVENTS_TOPIC = "compensating-events";
    private static final String JSON_PAYLOAD = "{\"id\":\"test\"}";

    private @Mock Environment env;
    private @Mock ObjectMapper objectMapper;
    private @Mock OutboxRepository outboxRepository;
    private @InjectMocks OutboxService outboxService;

    // шаблон: <тестируемый-метод>_<метод-который-является-точкой-возвращаемого-значения>_<возвращаемое-значение>

    @Test
    void saveBalanceTopUpCompletedEvent_delete_CompletesSuccessfully() {
        // Arrange
        UUID userId = UUID.randomUUID();
        BalanceTopUpCompletedEvent event = new BalanceTopUpCompletedEvent(
                "user@pressf.by", "Balance Topped Up", "Success!"
        );

        when(env.getRequiredProperty("r-email-w-payment.topic.name")).thenReturn(R_EMAIL_W_PAYMENT_TOPIC);
        when(objectMapper.writeValueAsString(event)).thenReturn(JSON_PAYLOAD);
        when(outboxRepository.saveAndFlush(any(OutboxEntity.class))).thenReturn(mock(OutboxEntity.class));

        // Act
        assertDoesNotThrow(() -> outboxService.saveBalanceTopUpCompletedEvent(userId, event));

        // Assert
        ArgumentCaptor<OutboxEntity> entityCaptor = ArgumentCaptor.forClass(OutboxEntity.class);
        InOrder inOrder = inOrder(outboxRepository);
        inOrder.verify(outboxRepository, times(1)).saveAndFlush(entityCaptor.capture());
        inOrder.verify(outboxRepository, times(1)).delete(entityCaptor.getValue());

        OutboxEntity savedEntity = entityCaptor.getValue();
        assertThat(savedEntity.getTopic()).isEqualTo(R_EMAIL_W_PAYMENT_TOPIC);
        assertThat(savedEntity.getMessageKey()).isEqualTo(userId);
        assertThat(savedEntity.getPayload()).isEqualTo(JSON_PAYLOAD);
        assertThat(savedEntity.getTypeId()).isEqualTo(BalanceTopUpCompletedEvent.class.getName());
        assertThat(savedEntity.getMessageId()).isNotNull();
        assertThat(savedEntity.getMessageId().version()).isEqualTo(7);
    }

    @Test
    void savePaymentChargedEvent_delete_CompletesSuccessfully() {
        // Arrange
        UUID orderId = UUID.randomUUID();
        PaymentChargedEvent event = new PaymentChargedEvent(
                orderId, UUID.randomUUID(), "testUser", BigDecimal.TEN
        );

        when(env.getRequiredProperty("successful-events.topic.name")).thenReturn(SUCCESSFUL_EVENTS_TOPIC);
        when(objectMapper.writeValueAsString(event)).thenReturn(JSON_PAYLOAD);
        when(outboxRepository.saveAndFlush(any(OutboxEntity.class))).thenReturn(mock(OutboxEntity.class));

        // Act
        assertDoesNotThrow(() -> outboxService.savePaymentChargedEvent(orderId, event));

        // Assert
        ArgumentCaptor<OutboxEntity> entityCaptor = ArgumentCaptor.forClass(OutboxEntity.class);
        InOrder inOrder = inOrder(outboxRepository);
        inOrder.verify(outboxRepository, times(1)).saveAndFlush(entityCaptor.capture());
        inOrder.verify(outboxRepository, times(1)).delete(entityCaptor.getValue());

        OutboxEntity savedEntity = entityCaptor.getValue();
        assertThat(savedEntity.getTopic()).isEqualTo(SUCCESSFUL_EVENTS_TOPIC);
        assertThat(savedEntity.getMessageKey()).isEqualTo(orderId);
        assertThat(savedEntity.getPayload()).isEqualTo(JSON_PAYLOAD);
        assertThat(savedEntity.getTypeId()).isEqualTo(PaymentChargedEvent.class.getName());
        assertThat(savedEntity.getMessageId()).isNotNull();
        assertThat(savedEntity.getMessageId().version()).isEqualTo(7);
    }

    @Test
    void savePaymentRefundedEvent_delete_CompletesSuccessfully() {
        // Arrange
        UUID orderId = UUID.randomUUID();
        PaymentRefundedEvent event = new PaymentRefundedEvent(orderId, "testUser");

        when(env.getRequiredProperty("compensating-events.topic.name")).thenReturn(COMPENSATING_EVENTS_TOPIC);
        when(objectMapper.writeValueAsString(event)).thenReturn(JSON_PAYLOAD);
        when(outboxRepository.saveAndFlush(any(OutboxEntity.class))).thenReturn(mock(OutboxEntity.class));

        // Act
        assertDoesNotThrow(() -> outboxService.savePaymentRefundedEvent(orderId, event));

        // Assert
        ArgumentCaptor<OutboxEntity> entityCaptor = ArgumentCaptor.forClass(OutboxEntity.class);
        InOrder inOrder = inOrder(outboxRepository);
        inOrder.verify(outboxRepository, times(1)).saveAndFlush(entityCaptor.capture());
        inOrder.verify(outboxRepository, times(1)).delete(entityCaptor.getValue());

        OutboxEntity savedEntity = entityCaptor.getValue();
        assertThat(savedEntity.getTopic()).isEqualTo(COMPENSATING_EVENTS_TOPIC);
        assertThat(savedEntity.getMessageKey()).isEqualTo(orderId);
        assertThat(savedEntity.getPayload()).isEqualTo(JSON_PAYLOAD);
        assertThat(savedEntity.getTypeId()).isEqualTo(PaymentRefundedEvent.class.getName());
        assertThat(savedEntity.getMessageId()).isNotNull();
        assertThat(savedEntity.getMessageId().version()).isEqualTo(7);
    }
}
