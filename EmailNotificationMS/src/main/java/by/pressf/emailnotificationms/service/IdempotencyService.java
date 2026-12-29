package by.pressf.emailnotificationms.service;

import by.pressf.core.exceptions.DuplicateMessageException;
import by.pressf.emailnotificationms.dao.repository.EventRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.NullMarked;
import org.springframework.stereotype.Service;

import java.util.UUID;

@Slf4j
@Service @NullMarked
@RequiredArgsConstructor
public class IdempotencyService {
    private final EventRepository eventRepository;

    public void idempotenceCheck(UUID messageId, String nameClass) {
        int insertedRows = eventRepository.insertIfNotExists(messageId);
        if (insertedRows == 0) {
            throw new DuplicateMessageException(messageId);
        }

        log.info("The message {} with messageId={} passed the idempotence check", nameClass, messageId);
    }
}
