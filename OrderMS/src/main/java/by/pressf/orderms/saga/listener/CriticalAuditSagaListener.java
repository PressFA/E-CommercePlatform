package by.pressf.orderms.saga.listener;

import by.pressf.core.dto.orchestration.events.order.OrderRejectionFailedEvent;
import by.pressf.core.dto.orchestration.events.payment.PaymentRefundFailedEvent;
import by.pressf.core.dto.orchestration.events.product.ProductReservationCancelFailedEvent;
import by.pressf.core.dto.orchestration.events.user.UserBalanceDebitCancelFailedEvent;
import by.pressf.core.exceptions.DuplicateMessageException;
import by.pressf.core.exceptions.NotRetryableException;
import by.pressf.orderms.saga.handler.CriticalAuditSagaHandler;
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
public class CriticalAuditSagaListener { // Здесь критические события, что компенсация в микросервисе не произошла
    private final CriticalAuditSagaHandler handler;

    @KafkaHandler
    public void handle(@Payload OrderRejectionFailedEvent event,
                       @Header("message_id") String messageId) {
        try {
            log.error("The OrderRejectionFailedEvent event from the errors-compensating-events topic has been received");

            handler.handleOrderRejectionFailedEvent(event, UUID.fromString(messageId));
        } catch (DuplicateMessageException e) {
            log.warn(e.getMessage());
        } catch (NonTransientDataAccessException e) {
            log.error(e.getMessage());
            throw new NotRetryableException(e);
        }
    }

    @KafkaHandler
    public void handle(@Payload ProductReservationCancelFailedEvent event,
                       @Header("message_id") String messageId) {
        try {
            log.error("The ProductReservationCanceledEvent event from the errors-compensating-events topic has been received");

            handler.handleProductReservationCancelFailedEvent(event, UUID.fromString(messageId));
        } catch (DuplicateMessageException e) {
            log.warn(e.getMessage());
        } catch (NonTransientDataAccessException e) {
            log.error(e.getMessage());
            throw new NotRetryableException(e);
        }
    }

    @KafkaHandler
    public void handle(@Payload PaymentRefundFailedEvent event,
                       @Header("message_id") String messageId) {
        try {
            log.error("The PaymentRefundFailedEvent event from the errors-compensating-events topic has been received");

            handler.handlePaymentRefundFailedEvent(event, UUID.fromString(messageId));
        } catch (DuplicateMessageException e) {
            log.warn(e.getMessage());
        } catch (NonTransientDataAccessException e) {
            log.error(e.getMessage());
            throw new NotRetryableException(e);
        }
    }

    @KafkaHandler
    public void handle(@Payload UserBalanceDebitCancelFailedEvent event,
                       @Header("message_id") String messageId) {
        try {
            log.error("The UserBalanceDebitCancelFailedEvent event from the errors-compensating-events topic has been received");

            handler.handleUserBalanceDebitCancelFailedEvent(event, UUID.fromString(messageId));
        } catch (DuplicateMessageException e) {
            log.warn(e.getMessage());
        } catch (NonTransientDataAccessException e) {
            log.error(e.getMessage());
            throw new NotRetryableException(e);
        }
    }
}
