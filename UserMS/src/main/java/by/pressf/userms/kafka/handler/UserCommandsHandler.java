package by.pressf.userms.kafka.handler;

import by.pressf.core.dto.orchestration.commands.user.CancelUserBalanceDebitCommand;
import by.pressf.core.dto.orchestration.commands.user.DebitUserBalanceCommand;
import by.pressf.core.dto.orchestration.events.user.UserBalanceDebitCanceledEvent;
import by.pressf.core.dto.orchestration.events.user.UserBalanceDebitedEvent;
import by.pressf.userms.dto.internal.UserBalanceRequest;
import by.pressf.userms.service.IdempotencyService;
import by.pressf.userms.service.OutboxService;
import by.pressf.userms.service.UserService;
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
public class UserCommandsHandler {
    private final UserService userService;
    private final OutboxService outboxService;
    private final IdempotencyService idempotencyService;

    public void handleDebitUserBalanceCommand(DebitUserBalanceCommand command, UUID messageId) {
        idempotencyService.idempotenceCheck(messageId, command.getClass().getSimpleName());

        userService.debitUserBalance(new UserBalanceRequest(command.userId(), command.amount()));
        log.info("Debiting a user's balance with id {}", command.userId());

        UserBalanceDebitedEvent event = new UserBalanceDebitedEvent(
                command.orderId(),
                command.userId(),
                command.username(),
                command.amount()
        );

        outboxService.saveUserBalanceDebitedEvent(command.orderId(), event);
    }

    public void handleCancelUserBalanceDebitCommand(CancelUserBalanceDebitCommand command, UUID messageId) {
        idempotencyService.idempotenceCheck(messageId, command.getClass().getSimpleName());

        userService.creditUserBalance(new UserBalanceRequest(command.userId(), command.amount()));
        log.info("The balance of the user with ID {} has been topped up", command.userId());

        UserBalanceDebitCanceledEvent event = new UserBalanceDebitCanceledEvent(
                command.orderId(),
                command.username()
        );

        outboxService.saveUserBalanceDebitCanceledEvent(command.orderId(), event);
    }
}
