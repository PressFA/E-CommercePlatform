package by.pressf.paymentms.dto;

import java.math.BigDecimal;
import java.util.UUID;

public record UserBalanceRequest(UUID idempotencyKey,
                                 UUID userId,
                                 BigDecimal amount) {
}
