package by.pressf.paymentms.service;

import by.pressf.core.dto.choreography.events.BalanceTopUpCompletedEvent;
import by.pressf.core.dto.orchestration.events.payment.PaymentChargedEvent;
import by.pressf.core.dto.orchestration.events.payment.PaymentRefundedEvent;
import by.pressf.core.exceptions.EventException;
import by.pressf.paymentms.dao.entity.OutboxEntity;
import by.pressf.paymentms.dao.repository.OutboxRepository;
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

    public void saveBalanceTopUpCompletedEvent(UUID messageKey, BalanceTopUpCompletedEvent messageValue) {
        saveKafkaMessage(env.getRequiredProperty("r-email-w-payment.topic.name"), messageKey, messageValue);
    }

    public void savePaymentChargedEvent(UUID messageKey, PaymentChargedEvent messageValue) {
        saveKafkaMessage(env.getRequiredProperty("order-saga-replies.topic.name"), messageKey, messageValue);
    }

    public void savePaymentRefundedEvent(UUID messageKey, PaymentRefundedEvent messageValue) {
        saveKafkaMessage(env.getRequiredProperty("order-saga-replies.topic.name"), messageKey, messageValue);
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
