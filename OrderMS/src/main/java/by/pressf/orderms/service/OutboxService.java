package by.pressf.orderms.service;

import by.pressf.core.dto.orchestration.commands.emailnotification.SendEmailOrderCommand;
import by.pressf.core.dto.orchestration.commands.order.ConfirmOrderCommand;
import by.pressf.core.dto.orchestration.commands.order.RejectOrderCommand;
import by.pressf.core.dto.orchestration.commands.payment.ChargePaymentCommand;
import by.pressf.core.dto.orchestration.commands.payment.RefundPaymentCommand;
import by.pressf.core.dto.orchestration.commands.product.CancelProductReservationCommand;
import by.pressf.core.dto.orchestration.commands.product.ReserveProductCommand;
import by.pressf.core.dto.orchestration.commands.user.CancelUserBalanceDebitCommand;
import by.pressf.core.dto.orchestration.commands.user.DebitUserBalanceCommand;
import by.pressf.core.dto.orchestration.events.order.OrderCompletedEvent;
import by.pressf.core.dto.orchestration.events.order.OrderCreatedEvent;
import by.pressf.core.dto.orchestration.events.order.OrderRejectedEvent;
import by.pressf.core.exceptions.EventException;
import by.pressf.orderms.dao.entity.OutboxEntity;
import by.pressf.orderms.dao.repository.OutboxRepository;
import com.github.f4b6a3.uuid.UuidCreator;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.NullMarked;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.ObjectMapper;

import java.util.UUID;

@Slf4j
@Service @NullMarked
@RequiredArgsConstructor
public class OutboxService {
    private final Environment env;
    private final ObjectMapper objectMapper;
    private final OutboxRepository outboxRepository;

    public void saveOrderCreatedEvent(UUID messageKey, OrderCreatedEvent messageValue) {
        saveKafkaMessage(env.getRequiredProperty("order-saga-replies.topic.name"), messageKey, messageValue);
    }

    public void saveOrderCompletedEvent(UUID messageKey, OrderCompletedEvent messageValue) {
        saveKafkaMessage(env.getRequiredProperty("order-saga-replies.topic.name"), messageKey, messageValue);
    }

    public void saveOrderRejectedEvent(UUID messageKey, OrderRejectedEvent messageValue) {
        saveKafkaMessage(env.getRequiredProperty("order-saga-replies.topic.name"), messageKey, messageValue);
    }

    // ForwardSagaHandler
    public void saveReserveProductCommand(UUID messageKey, ReserveProductCommand messageValue) {
        saveKafkaMessage(env.getRequiredProperty("product.commands.topic.name"), messageKey, messageValue);
    }

    // ForwardSagaHandler
    public void saveChargePaymentCommand(UUID messageKey, ChargePaymentCommand messageValue) {
        saveKafkaMessage(env.getRequiredProperty("payment.commands.topic.name"), messageKey, messageValue);
    }

    // ForwardSagaHandler
    public void saveDebitUserBalanceCommand(UUID messageKey, DebitUserBalanceCommand messageValue) {
        saveKafkaMessage(env.getRequiredProperty("user.commands.topic.name"), messageKey, messageValue);
    }

    // ForwardSagaHandler
    public void saveConfirmOrderCommand(UUID messageKey, ConfirmOrderCommand messageValue) {
        saveKafkaMessage(env.getRequiredProperty("order.commands.topic.name"), messageKey, messageValue);
    }

    // CriticalAuditSagaHandler & RollbackSagaHandler
    public void saveSendEmailOrderCommand(UUID messageKey, SendEmailOrderCommand messageValue) {
        saveKafkaMessage(env.getRequiredProperty("email-notification.commands.topic.name"), messageKey, messageValue);
    }

    // CompensationSagaHandler & CriticalAuditSagaHandler & RollbackSagaHandler
    public void saveRefundPaymentCommand(UUID messageKey, RefundPaymentCommand messageValue) {
        saveKafkaMessage(env.getRequiredProperty("payment.commands.topic.name"), messageKey, messageValue);
    }

    // CompensationSagaHandler
    public void saveCancelUserBalanceDebitCommand(UUID messageKey, CancelUserBalanceDebitCommand messageValue) {
        saveKafkaMessage(env.getRequiredProperty("user.commands.topic.name"), messageKey, messageValue);
    }

    // CompensationSagaHandler & CriticalAuditSagaHandler & RollbackSagaHandler
    public void saveRejectOrderCommand(UUID messageKey, RejectOrderCommand messageValue) {
        saveKafkaMessage(env.getRequiredProperty("order.commands.topic.name"), messageKey, messageValue);
    }

    // CompensationSagaHandler & CriticalAuditSagaHandler & RollbackSagaHandler
    public void saveCancelProductReservationCommand(UUID messageKey, CancelProductReservationCommand messageValue) {
        saveKafkaMessage(env.getRequiredProperty("product.commands.topic.name"), messageKey, messageValue);
    }

    @Transactional
    public void saveEventException(EventException e) {
        saveKafkaMessage(e.getTopicName(), e.getKey(), e.getValue());
    }

    private void saveKafkaMessage(String topic, UUID messageKey, Object messageValue) {
        UUID messageId = UuidCreator.getTimeOrderedEpoch();

        OutboxEntity outboxEntity = OutboxEntity.builder()
                .topic(topic)
                .messageKey(messageKey)
                .payload(objectMapper.writeValueAsString(messageValue))
                .typeId(messageValue.getClass().getName())
                .messageId(messageId)
                .build();

        outboxRepository.saveAndFlush(outboxEntity);
        outboxRepository.delete(outboxEntity);

        log.info("The {} message with messageId={} has been saved to outbox table for topic {}",
                messageValue.getClass().getSimpleName(), messageId, topic);
    }
}
