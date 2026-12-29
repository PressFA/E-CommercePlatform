package by.pressf.paymentms.dto;

import java.util.UUID;

public record RefundPaymentRequest(UUID idempotencyKey,
                                   UUID orderId) {
}
