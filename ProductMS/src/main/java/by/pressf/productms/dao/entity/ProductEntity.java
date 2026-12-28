package by.pressf.productms.dao.entity;

import jakarta.persistence.*;
import lombok.*;
import org.hibernate.annotations.UuidGenerator;

import java.math.BigDecimal;
import java.util.UUID;

@Builder
@Setter @Getter
@NoArgsConstructor
@AllArgsConstructor
@Entity @Table(name = "products")
public class ProductEntity {
    @Id @UuidGenerator(style = UuidGenerator.Style.VERSION_7)
    private UUID id;
    @Column(nullable = false, unique = true, updatable = false, length = 50)
    private String name;
    @Column(nullable = false)
    private Integer quantity;
    @Column(nullable = false)
    private BigDecimal price;
    @Version
    @Column(nullable = false)
    private Integer version;
}
