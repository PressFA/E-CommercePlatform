package by.pressf.emailnotificationms.unit.service;

import by.pressf.core.exceptions.DuplicateMessageException;
import by.pressf.emailnotificationms.dao.repository.EventRepository;
import by.pressf.emailnotificationms.service.IdempotencyService;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
public class IdempotencyServiceUnitTests {
    private @Mock EventRepository eventRepository;
    private @InjectMocks IdempotencyService idempotencyService;

    // шаблон: <тестируемый-метод>_<метод-который-является-точкой-возвращаемого-значения>_<возвращаемое-значение>

    @Test
    void idempotenceCheck_insertIfNotExists_ThrowDuplicateMessageException() {
        // Arrange
        when(eventRepository.insertIfNotExists(any(UUID.class))).thenReturn(0);

        // Act & Assert
        assertThrows(DuplicateMessageException.class,
                () -> idempotencyService.idempotenceCheck(UUID.randomUUID(), "Event"));

        verify(eventRepository, times(1)).insertIfNotExists(any(UUID.class));
    }

    @Test
    void idempotenceCheck_this_ReturnVoid() {
        // Arrange
        when(eventRepository.insertIfNotExists(any(UUID.class))).thenReturn(1);

        // Act
        idempotencyService.idempotenceCheck(UUID.randomUUID(), "Event");

        // Assert
        verify(eventRepository, times(1)).insertIfNotExists(any(UUID.class));
    }
}
