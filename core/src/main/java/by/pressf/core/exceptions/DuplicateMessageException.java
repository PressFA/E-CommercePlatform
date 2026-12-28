package by.pressf.core.exceptions;

import java.util.UUID;

public class DuplicateMessageException extends RuntimeException {
    public DuplicateMessageException(UUID messageId) {
        super("Duplicate message detected: message with ID " + messageId + " has already been processed!");
    }
}
