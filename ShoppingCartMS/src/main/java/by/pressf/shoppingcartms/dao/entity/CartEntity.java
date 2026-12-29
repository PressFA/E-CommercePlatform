package by.pressf.shoppingcartms.dao.entity;

import jakarta.persistence.*;
import lombok.*;
import org.hibernate.annotations.UuidGenerator;

import java.util.UUID;

@Builder
@Setter @Getter
@NoArgsConstructor
@AllArgsConstructor
@Entity @Table(name = "shopping_carts")
public class CartEntity {
    @Id @UuidGenerator(style = UuidGenerator.Style.VERSION_7)
    private UUID id;
    @Column(name = "user_id", nullable = false, updatable = false)
    private UUID userId;
    @Column(name = "product_id", nullable = false, updatable = false)
    private UUID productId;
    @Column(nullable = false)
    private Integer quantity;
}
