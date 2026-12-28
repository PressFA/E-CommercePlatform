package by.pressf.userms.unit.service;

import by.pressf.core.dto.choreography.events.BalanceTopUpFailedEvent;
import by.pressf.core.dto.choreography.events.UserBalanceCreditedEvent;
import by.pressf.core.dto.orchestration.events.user.UserBalanceDebitCanceledEvent;
import by.pressf.core.dto.orchestration.events.user.UserBalanceDebitedEvent;
import by.pressf.userms.dao.entity.OutboxEntity;
import by.pressf.userms.dao.repository.OutboxRepository;
import by.pressf.userms.service.OutboxService;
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
    private static final String R_PAYMENT_W_USER_TOPIC = "r-payment-w-user-events";
    private static final String SUCCESSFUL_EVENTS_TOPIC = "successful-events";
    private static final String COMPENSATING_EVENTS_TOPIC = "compensating-events";
    private static final String R_EMAIL_W_USER_TOPIC = "r-email-w-user-events";
    private static final String JSON_PAYLOAD = "{\"id\":\"test\"}";

    private @Mock Environment env;
    private @Mock ObjectMapper objectMapper;
    private @Mock OutboxRepository outboxRepository;
    private @InjectMocks OutboxService outboxService;

    // шаблон: <тестируемый-метод>_<метод-который-является-точкой-возвращаемого-значения>_<возвращаемое-значение>

    @Test
    void saveUserBalanceCreditedEvent_delete_CompletesSuccessfully() {
        // Arrange
        UUID userId = UUID.randomUUID();
        UserBalanceCreditedEvent event = new UserBalanceCreditedEvent(
                userId, "user@pressf.by", BigDecimal.TEN
        );

        when(env.getRequiredProperty("r-payment-w-user.topic.name")).thenReturn(R_PAYMENT_W_USER_TOPIC);
        when(objectMapper.writeValueAsString(event)).thenReturn(JSON_PAYLOAD);
        when(outboxRepository.saveAndFlush(any(OutboxEntity.class))).thenReturn(mock(OutboxEntity.class));

        // Act
        assertDoesNotThrow(() -> outboxService.saveUserBalanceCreditedEvent(userId, event));

        // Assert
        ArgumentCaptor<OutboxEntity> entityCaptor = ArgumentCaptor.forClass(OutboxEntity.class);
        InOrder inOrder = inOrder(outboxRepository);
        inOrder.verify(outboxRepository, times(1)).saveAndFlush(entityCaptor.capture());
        inOrder.verify(outboxRepository, times(1)).delete(entityCaptor.getValue());

        OutboxEntity savedEntity = entityCaptor.getValue();
        assertThat(savedEntity.getTopic()).isEqualTo(R_PAYMENT_W_USER_TOPIC);
        assertThat(savedEntity.getMessageKey()).isEqualTo(userId);
        assertThat(savedEntity.getPayload()).isEqualTo(JSON_PAYLOAD);
        assertThat(savedEntity.getTypeId()).isEqualTo(UserBalanceCreditedEvent.class.getName());
        assertThat(savedEntity.getMessageId()).isNotNull();
        assertThat(savedEntity.getMessageId().version()).isEqualTo(7);
    }

    @Test
    void saveUserBalanceDebitedEvent_delete_CompletesSuccessfully() {
        // Arrange
        UUID orderId = UUID.randomUUID();
        UserBalanceDebitedEvent event = new UserBalanceDebitedEvent(
                orderId, UUID.randomUUID(), "user@pressf.by", BigDecimal.TEN
        );

        when(env.getRequiredProperty("successful-events.topic.name")).thenReturn(SUCCESSFUL_EVENTS_TOPIC);
        when(objectMapper.writeValueAsString(event)).thenReturn(JSON_PAYLOAD);
        when(outboxRepository.saveAndFlush(any(OutboxEntity.class))).thenReturn(mock(OutboxEntity.class));

        // Act
        assertDoesNotThrow(() -> outboxService.saveUserBalanceDebitedEvent(orderId, event));

        // Assert
        ArgumentCaptor<OutboxEntity> entityCaptor = ArgumentCaptor.forClass(OutboxEntity.class);
        InOrder inOrder = inOrder(outboxRepository);
        inOrder.verify(outboxRepository, times(1)).saveAndFlush(entityCaptor.capture());
        inOrder.verify(outboxRepository, times(1)).delete(entityCaptor.getValue());

        OutboxEntity savedEntity = entityCaptor.getValue();
        assertThat(savedEntity.getTopic()).isEqualTo(SUCCESSFUL_EVENTS_TOPIC);
        assertThat(savedEntity.getMessageKey()).isEqualTo(orderId);
        assertThat(savedEntity.getPayload()).isEqualTo(JSON_PAYLOAD);
        assertThat(savedEntity.getTypeId()).isEqualTo(UserBalanceDebitedEvent.class.getName());
        assertThat(savedEntity.getMessageId()).isNotNull();
        assertThat(savedEntity.getMessageId().version()).isEqualTo(7);
    }

    @Test
    void saveUserBalanceDebitCanceledEvent_delete_CompletesSuccessfully() {
        // Arrange
        UUID orderId = UUID.randomUUID();
        UserBalanceDebitCanceledEvent event = new UserBalanceDebitCanceledEvent(orderId, "user@pressf.by");

        when(env.getRequiredProperty("compensating-events.topic.name")).thenReturn(COMPENSATING_EVENTS_TOPIC);
        when(objectMapper.writeValueAsString(event)).thenReturn(JSON_PAYLOAD);
        when(outboxRepository.saveAndFlush(any(OutboxEntity.class))).thenReturn(mock(OutboxEntity.class));

        // Act
        assertDoesNotThrow(() -> outboxService.saveUserBalanceDebitCanceledEvent(orderId, event));

        // Assert
        ArgumentCaptor<OutboxEntity> entityCaptor = ArgumentCaptor.forClass(OutboxEntity.class);
        InOrder inOrder = inOrder(outboxRepository);
        inOrder.verify(outboxRepository, times(1)).saveAndFlush(entityCaptor.capture());
        inOrder.verify(outboxRepository, times(1)).delete(entityCaptor.getValue());

        OutboxEntity savedEntity = entityCaptor.getValue();
        assertThat(savedEntity.getTopic()).isEqualTo(COMPENSATING_EVENTS_TOPIC);
        assertThat(savedEntity.getMessageKey()).isEqualTo(orderId);
        assertThat(savedEntity.getPayload()).isEqualTo(JSON_PAYLOAD);
        assertThat(savedEntity.getTypeId()).isEqualTo(UserBalanceDebitCanceledEvent.class.getName());
        assertThat(savedEntity.getMessageId()).isNotNull();
        assertThat(savedEntity.getMessageId().version()).isEqualTo(7);
    }

    @Test
    void saveBalanceTopUpFailedEvent_delete_CompletesSuccessfully() {
        // Arrange
        UUID userId = UUID.randomUUID();
        BalanceTopUpFailedEvent event = new BalanceTopUpFailedEvent(
                "user@pressf.by", "Balance Top-Up Failed", "Payment error"
        );

        when(env.getRequiredProperty("r-email-w-user.topic.name")).thenReturn(R_EMAIL_W_USER_TOPIC);
        when(objectMapper.writeValueAsString(event)).thenReturn(JSON_PAYLOAD);
        when(outboxRepository.saveAndFlush(any(OutboxEntity.class))).thenReturn(mock(OutboxEntity.class));

        // Act
        assertDoesNotThrow(() -> outboxService.saveBalanceTopUpFailedEvent(userId, event));

        // Assert
        ArgumentCaptor<OutboxEntity> entityCaptor = ArgumentCaptor.forClass(OutboxEntity.class);
        InOrder inOrder = inOrder(outboxRepository);
        inOrder.verify(outboxRepository, times(1)).saveAndFlush(entityCaptor.capture());
        inOrder.verify(outboxRepository, times(1)).delete(entityCaptor.getValue());

        OutboxEntity savedEntity = entityCaptor.getValue();
        assertThat(savedEntity.getTopic()).isEqualTo(R_EMAIL_W_USER_TOPIC);
        assertThat(savedEntity.getMessageKey()).isEqualTo(userId);
        assertThat(savedEntity.getPayload()).isEqualTo(JSON_PAYLOAD);
        assertThat(savedEntity.getTypeId()).isEqualTo(BalanceTopUpFailedEvent.class.getName());
        assertThat(savedEntity.getMessageId()).isNotNull();
        assertThat(savedEntity.getMessageId().version()).isEqualTo(7);
    }
}
