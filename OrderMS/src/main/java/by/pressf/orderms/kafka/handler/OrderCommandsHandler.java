package by.pressf.orderms.kafka.handler;

import by.pressf.core.dto.orchestration.commands.order.ConfirmOrderCommand;
import by.pressf.core.dto.orchestration.commands.order.RejectOrderCommand;
import by.pressf.core.dto.orchestration.events.order.OrderCompletedEvent;
import by.pressf.core.dto.orchestration.events.order.OrderRejectedEvent;
import by.pressf.orderms.service.IdempotencyService;
import by.pressf.orderms.service.OrderService;
import by.pressf.orderms.service.OutboxService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.NullMarked;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

@Slf4j
@Transactional
@Component @NullMarked
@RequiredArgsConstructor
public class OrderCommandsHandler {
    private final OrderService orderService;
    private final OutboxService outboxService;
    private final IdempotencyService idempotencyService;

    public void handleConfirmOrderCommand(ConfirmOrderCommand command, UUID messageId) {
        idempotencyService.idempotenceCheck(messageId, command.getClass().getSimpleName());

        orderService.approveOrder(command.orderId());
        log.info("The order with the ID {} has been approved", command.orderId());

        OrderCompletedEvent event = new OrderCompletedEvent(command.orderId(), command.username());

        outboxService.saveOrderCompletedEvent(command.orderId(), event);
    }

    public void handleRejectOrderCommand(RejectOrderCommand command, UUID messageId) {
        idempotencyService.idempotenceCheck(messageId, command.getClass().getSimpleName());

        orderService.rejectOrder(command.orderId());
        log.warn("The order with ID {} has been rejected", command.orderId());

        OrderRejectedEvent event = new OrderRejectedEvent(command.orderId(), command.username());

        outboxService.saveOrderRejectedEvent(command.orderId(), event);
    }
}
