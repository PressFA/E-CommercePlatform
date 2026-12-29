package by.pressf.orderms.dao.entity;

import by.pressf.orderms.dao.entity.status.OrderHistoryStatus;
import jakarta.persistence.*;
import lombok.*;
import org.hibernate.annotations.UuidGenerator;

import java.time.LocalDateTime;
import java.time.temporal.ChronoUnit;
import java.util.UUID;

@Builder
@Setter @Getter
@NoArgsConstructor
@AllArgsConstructor
@Entity @Table(name = "orders_history")
public class OrderHistoryEntity {
    @Id @UuidGenerator(style = UuidGenerator.Style.VERSION_7)
    private UUID id;
    @Column(name = "order_id", nullable = false, updatable = false)
    private UUID orderId;
    @Column(nullable = false, updatable = false, length = 12)
    @Enumerated(EnumType.STRING)
    private OrderHistoryStatus status;
    @Builder.Default
    @Column(name = "created_at", nullable = false, updatable = false)
    private LocalDateTime createdAt = LocalDateTime.now().truncatedTo(ChronoUnit.MICROS);
    @Column(nullable = false, updatable = false)
    private String reason;
}
