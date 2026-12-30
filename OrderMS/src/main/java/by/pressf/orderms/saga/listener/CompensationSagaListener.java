package by.pressf.orderms.saga.listener;

import by.pressf.core.dto.orchestration.events.order.OrderCompletionFailedEvent;
import by.pressf.core.dto.orchestration.events.payment.PaymentChargeFailedEvent;
import by.pressf.core.dto.orchestration.events.product.ProductReservationFailedEvent;
import by.pressf.core.dto.orchestration.events.user.UserBalanceDebitFailedEvent;
import by.pressf.core.exceptions.DuplicateMessageException;
import by.pressf.core.exceptions.NotRetryableException;
import by.pressf.orderms.saga.handler.CompensationSagaHandler;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.NonTransientDataAccessException;
import org.springframework.kafka.annotation.KafkaHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import java.util.UUID;

@Slf4j
@Component
@RequiredArgsConstructor
@KafkaListener(topics = "${order-saga-replies.topic.name}", groupId = "order-saga")
public class CompensationSagaListener { // Здесь события, когда отправляем первые команды на откат
    private final CompensationSagaHandler handler;

    @KafkaHandler
    public void handle(@Payload ProductReservationFailedEvent event,
                       @Header("message_id") String messageId) {
        try {
            log.warn("The ProductReservationFailedEvent event from the errors-successful-events topic has been received");

            handler.handleProductReservationFailedEvent(event, UUID.fromString(messageId));
        } catch (DuplicateMessageException e) {
            log.warn(e.getMessage());
        } catch (NonTransientDataAccessException e) {
            log.error(e.getMessage());
            throw new NotRetryableException(e);
        }
    }

    @KafkaHandler
    public void handle(@Payload PaymentChargeFailedEvent event,
                       @Header("message_id") String messageId) {
        try {
            log.warn("The PaymentChargeFailedEvent event from the errors-successful-events topic has been received");

            handler.handlePaymentChargeFailedEvent(event, UUID.fromString(messageId));
        } catch (DuplicateMessageException e) {
            log.warn(e.getMessage());
        } catch (NonTransientDataAccessException e) {
            log.error(e.getMessage());
            throw new NotRetryableException(e);
        }
    }

    @KafkaHandler
    public void handle(@Payload UserBalanceDebitFailedEvent event,
                       @Header("message_id") String messageId) {
        try {
            log.warn("The UserBalanceDebitFailedEvent event from the errors-successful-events topic has been received");

            handler.handleUserBalanceDebitFailedEvent(event, UUID.fromString(messageId));
        } catch (DuplicateMessageException e) {
            log.warn(e.getMessage());
        } catch (NonTransientDataAccessException e) {
            log.error(e.getMessage());
            throw new NotRetryableException(e);
        }
    }

    @KafkaHandler
    public void handle(@Payload OrderCompletionFailedEvent event,
                       @Header("message_id") String messageId) {
        try {
            log.warn("The OrderCompletionFailedEvent event from the errors-successful-events topic has been received");

            handler.handleOrderCompletionFailedEvent(event, UUID.fromString(messageId));
        } catch (DuplicateMessageException e) {
            log.warn(e.getMessage());
        } catch (NonTransientDataAccessException e) {
            log.error(e.getMessage());
            throw new NotRetryableException(e);
        }
    }
}
