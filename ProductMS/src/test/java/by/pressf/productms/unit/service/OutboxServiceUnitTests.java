package by.pressf.productms.unit.service;

import by.pressf.core.dto.orchestration.events.product.ProductReservationCanceledEvent;
import by.pressf.core.dto.orchestration.events.product.ProductReservedEvent;
import by.pressf.productms.dao.entity.OutboxEntity;
import by.pressf.productms.dao.repository.OutboxRepository;
import by.pressf.productms.service.OutboxService;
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
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
public class OutboxServiceUnitTests {
    private static final String SUCCESSFUL_EVENTS_TOPIC = "successful-events";
    private static final String COMPENSATING_EVENTS_TOPIC = "compensating-events";
    private static final String JSON_PAYLOAD = "{\"orderId\":\"test\"}";

    private @Mock Environment env;
    private @Mock ObjectMapper objectMapper;
    private @Mock OutboxRepository outboxRepository;
    private @InjectMocks OutboxService outboxService;

    // шаблон: <тестируемый-метод>_<метод-который-является-точкой-возвращаемого-значения>_<возвращаемое-значение>

    @Test
    void saveProductReservedEvent_delete_CompletesSuccessfully() {
        // Arrange
        UUID orderId = UUID.randomUUID();
        ProductReservedEvent event = new ProductReservedEvent(
                orderId, UUID.randomUUID(), "testUser", BigDecimal.TEN
        );

        when(env.getRequiredProperty("successful-events.topic.name")).thenReturn(SUCCESSFUL_EVENTS_TOPIC);
        when(objectMapper.writeValueAsString(event)).thenReturn(JSON_PAYLOAD);
        when(outboxRepository.saveAndFlush(any(OutboxEntity.class))).thenReturn(mock(OutboxEntity.class));

        // Act
        assertDoesNotThrow(() -> outboxService.saveProductReservedEvent(orderId, event));

        // Assert
        ArgumentCaptor<OutboxEntity> entityCaptor = ArgumentCaptor.forClass(OutboxEntity.class);
        InOrder inOrder = inOrder(outboxRepository);
        inOrder.verify(outboxRepository, times(1)).saveAndFlush(entityCaptor.capture());
        inOrder.verify(outboxRepository, times(1)).delete(entityCaptor.getValue());

        OutboxEntity savedEntity = entityCaptor.getValue();
        assertThat(savedEntity.getTopic()).isEqualTo(SUCCESSFUL_EVENTS_TOPIC);
        assertThat(savedEntity.getMessageKey()).isEqualTo(orderId);
        assertThat(savedEntity.getPayload()).isEqualTo(JSON_PAYLOAD);
        assertThat(savedEntity.getTypeId()).isEqualTo(ProductReservedEvent.class.getName());
        assertThat(savedEntity.getMessageId()).isNotNull();
        assertThat(savedEntity.getMessageId().version()).isEqualTo(7);
    }

    @Test
    void saveProductReservationCanceledEvent_delete_CompletesSuccessfully() {
        // Arrange
        UUID orderId = UUID.randomUUID();
        ProductReservationCanceledEvent event = new ProductReservationCanceledEvent(orderId, "testUser");

        when(env.getRequiredProperty("compensating-events.topic.name")).thenReturn(COMPENSATING_EVENTS_TOPIC);
        when(objectMapper.writeValueAsString(event)).thenReturn(JSON_PAYLOAD);
        when(outboxRepository.saveAndFlush(any(OutboxEntity.class))).thenReturn(mock(OutboxEntity.class));

        // Act
        assertDoesNotThrow(() -> outboxService.saveProductReservationCanceledEvent(orderId, event));

        // Assert
        ArgumentCaptor<OutboxEntity> entityCaptor = ArgumentCaptor.forClass(OutboxEntity.class);
        InOrder inOrder = inOrder(outboxRepository);
        inOrder.verify(outboxRepository, times(1)).saveAndFlush(entityCaptor.capture());
        inOrder.verify(outboxRepository, times(1)).delete(entityCaptor.getValue());

        OutboxEntity savedEntity = entityCaptor.getValue();
        assertThat(savedEntity.getTopic()).isEqualTo(COMPENSATING_EVENTS_TOPIC);
        assertThat(savedEntity.getMessageKey()).isEqualTo(orderId);
        assertThat(savedEntity.getPayload()).isEqualTo(JSON_PAYLOAD);
        assertThat(savedEntity.getTypeId()).isEqualTo(ProductReservationCanceledEvent.class.getName());
        assertThat(savedEntity.getMessageId()).isNotNull();
        assertThat(savedEntity.getMessageId().version()).isEqualTo(7);
    }
}
