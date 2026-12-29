package by.pressf.orderms.unit.service;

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
import by.pressf.orderms.dao.entity.OutboxEntity;
import by.pressf.orderms.dao.repository.OutboxRepository;
import by.pressf.orderms.service.OutboxService;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.core.env.Environment;
import tools.jackson.databind.ObjectMapper;

import java.math.BigDecimal;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
public class OutboxServiceUnitTests {
    private static final String JSON_PAYLOAD = "{\"orderId\":\"test\"}";

    private @Mock Environment env;
    private @Mock ObjectMapper objectMapper;
    private @Mock OutboxRepository outboxRepository;
    private @InjectMocks OutboxService outboxService;

    // шаблон: <тестируемый-метод>_<метод-который-является-точкой-возвращаемого-значения>_<возвращаемое-значение>

    @ParameterizedTest @MethodSource("provideOutboxMessages")
    void saveKafkaMessage_delete_CompletesSuccessfully(
            Consumer<OutboxService> action,
            String topicProperty,
            String expectedTopic,
            UUID expectedKey,
            Object expectedMessage
    ) {
        // Arrange
        when(env.getRequiredProperty(topicProperty)).thenReturn(expectedTopic);
        when(objectMapper.writeValueAsString(expectedMessage)).thenReturn(JSON_PAYLOAD);
        when(outboxRepository.saveAndFlush(any(OutboxEntity.class))).thenReturn(mock(OutboxEntity.class));

        // Act
        assertDoesNotThrow(() -> action.accept(outboxService));

        // Assert
        ArgumentCaptor<OutboxEntity> entityCaptor = ArgumentCaptor.forClass(OutboxEntity.class);
        InOrder inOrder = inOrder(outboxRepository);
        inOrder.verify(outboxRepository, times(1)).saveAndFlush(entityCaptor.capture());
        inOrder.verify(outboxRepository, times(1)).delete(entityCaptor.getValue());

        OutboxEntity savedEntity = entityCaptor.getValue();
        assertThat(savedEntity.getTopic()).isEqualTo(expectedTopic);
        assertThat(savedEntity.getMessageKey()).isEqualTo(expectedKey);
        assertThat(savedEntity.getPayload()).isEqualTo(JSON_PAYLOAD);
        assertThat(savedEntity.getTypeId()).isEqualTo(expectedMessage.getClass().getName());
        assertThat(savedEntity.getMessageId()).isNotNull();
        assertThat(savedEntity.getMessageId().version()).isEqualTo(7);
    }

    private static Stream<Arguments> provideOutboxMessages() {
        UUID orderId = UUID.randomUUID();
        UUID userId = UUID.randomUUID();
        UUID productId = UUID.randomUUID();
        String username = "testUser";
        BigDecimal amount = BigDecimal.TEN;

        OrderCreatedEvent orderCreated = new OrderCreatedEvent(orderId, userId, username, productId, 2);
        OrderCompletedEvent orderCompleted = new OrderCompletedEvent(orderId, username);
        OrderRejectedEvent orderRejected = new OrderRejectedEvent(orderId, username);
        ReserveProductCommand reserveProduct = new ReserveProductCommand(orderId, productId, userId, username, 2);
        ChargePaymentCommand chargePayment = new ChargePaymentCommand(orderId, userId, username, amount);
        DebitUserBalanceCommand debitUser = new DebitUserBalanceCommand(orderId, userId, username, amount);
        ConfirmOrderCommand confirmOrder = new ConfirmOrderCommand(orderId, userId, username, amount);
        SendEmailOrderCommand sendEmail = new SendEmailOrderCommand(username, "Subject", "Body");
        RefundPaymentCommand refundPayment = new RefundPaymentCommand(orderId, username);
        CancelUserBalanceDebitCommand cancelDebit = new CancelUserBalanceDebitCommand(orderId, userId, username, amount);
        RejectOrderCommand rejectOrder = new RejectOrderCommand(orderId, username);
        CancelProductReservationCommand cancelReserve = new CancelProductReservationCommand(orderId, username);

        return Stream.of(
                Arguments.of(
                        Named.<Consumer<OutboxService>>of("saveOrderCreatedEvent",
                                s -> s.saveOrderCreatedEvent(orderId, orderCreated)),
                        "successful-events.topic.name", "successful-events", orderId, orderCreated
                ),
                Arguments.of(
                        Named.<Consumer<OutboxService>>of("saveOrderCompletedEvent",
                                s -> s.saveOrderCompletedEvent(orderId, orderCompleted)),
                        "successful-events.topic.name", "successful-events", orderId, orderCompleted
                ),
                Arguments.of(
                        Named.<Consumer<OutboxService>>of("saveOrderRejectedEvent",
                                s -> s.saveOrderRejectedEvent(orderId, orderRejected)),
                        "compensating-events.topic.name", "compensating-events", orderId, orderRejected
                ),
                Arguments.of(
                        Named.<Consumer<OutboxService>>of("saveReserveProductCommand",
                                s -> s.saveReserveProductCommand(orderId, reserveProduct)),
                        "product.commands.topic.name", "product-commands", orderId, reserveProduct
                ),
                Arguments.of(
                        Named.<Consumer<OutboxService>>of("saveChargePaymentCommand",
                                s -> s.saveChargePaymentCommand(orderId, chargePayment)),
                        "payment.commands.topic.name", "payment-commands", orderId, chargePayment
                ),
                Arguments.of(
                        Named.<Consumer<OutboxService>>of("saveDebitUserBalanceCommand",
                                s -> s.saveDebitUserBalanceCommand(orderId, debitUser)),
                        "user.commands.topic.name", "user-commands", orderId, debitUser
                ),
                Arguments.of(
                        Named.<Consumer<OutboxService>>of("saveConfirmOrderCommand",
                                s -> s.saveConfirmOrderCommand(orderId, confirmOrder)),
                        "order.commands.topic.name", "order-commands", orderId, confirmOrder
                ),
                Arguments.of(
                        Named.<Consumer<OutboxService>>of("saveSendEmailOrderCommand",
                                s -> s.saveSendEmailOrderCommand(orderId, sendEmail)),
                        "email-notification.commands.topic.name", "email-notification-commands", orderId, sendEmail
                ),
                Arguments.of(
                        Named.<Consumer<OutboxService>>of("saveRefundPaymentCommand",
                                s -> s.saveRefundPaymentCommand(orderId, refundPayment)),
                        "payment.commands.topic.name", "payment-commands", orderId, refundPayment
                ),
                Arguments.of(
                        Named.<Consumer<OutboxService>>of("saveCancelUserBalanceDebitCommand",
                                s -> s.saveCancelUserBalanceDebitCommand(orderId, cancelDebit)),
                        "user.commands.topic.name", "user-commands", orderId, cancelDebit
                ),
                Arguments.of(
                        Named.<Consumer<OutboxService>>of("saveRejectOrderCommand",
                                s -> s.saveRejectOrderCommand(orderId, rejectOrder)),
                        "order.commands.topic.name", "order-commands", orderId, rejectOrder
                ),
                Arguments.of(
                        Named.<Consumer<OutboxService>>of("saveCancelProductReservationCommand",
                                s -> s.saveCancelProductReservationCommand(orderId, cancelReserve)),
                        "product.commands.topic.name", "product-commands", orderId, cancelReserve
                )
        );
    }
}
