package by.pressf.productms.kafka.handler;

import by.pressf.core.dto.orchestration.commands.product.CancelProductReservationCommand;
import by.pressf.core.dto.orchestration.commands.product.ReserveProductCommand;
import by.pressf.core.dto.orchestration.events.product.ProductReservationCanceledEvent;
import by.pressf.core.dto.orchestration.events.product.ProductReservedEvent;
import by.pressf.productms.dto.internal.ProductReservationRequest;
import by.pressf.productms.service.IdempotencyService;
import by.pressf.productms.service.OutboxService;
import by.pressf.productms.service.ProductHistoryService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.NullMarked;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.util.UUID;

@Slf4j
@Transactional
@Component @NullMarked
@RequiredArgsConstructor
public class ProductCommandsHandler {
    private final OutboxService outboxService;
    private final IdempotencyService idempotencyService;
    private final ProductHistoryService productHistoryService;

    public void handleReserveProductCommand(ReserveProductCommand command, UUID messageId) {
        idempotencyService.idempotenceCheck(messageId, command.getClass().getSimpleName());

        ProductReservationRequest productReservation = new ProductReservationRequest(
                command.orderId(),
                command.productId(),
                command.quantity()
        );

        BigDecimal totalCostProduct = productHistoryService.reserveProduct(productReservation);
        log.info("The product for the order with the ID {} has been successfully reserved", command.orderId());

        ProductReservedEvent event = new ProductReservedEvent(
                command.orderId(),
                command.userId(),
                command.username(),
                totalCostProduct
        );

        outboxService.saveProductReservedEvent(command.orderId(), event);
    }

    public void handleCancelProductReservationCommand(CancelProductReservationCommand command, UUID messageId) {
        idempotencyService.idempotenceCheck(messageId, command.getClass().getSimpleName());

        productHistoryService.cancelProductReservation(command.orderId());
        log.warn("The product from the order with ID {} has been removed from the reservation", command.orderId());

        ProductReservationCanceledEvent event = new ProductReservationCanceledEvent(
                command.orderId(),
                command.username()
        );

        outboxService.saveProductReservationCanceledEvent(command.orderId(), event);
    }
}
