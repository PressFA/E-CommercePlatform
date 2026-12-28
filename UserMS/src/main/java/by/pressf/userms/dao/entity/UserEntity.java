package by.pressf.userms.dao.entity;

import jakarta.persistence.*;
import lombok.*;
import org.hibernate.annotations.UuidGenerator;

import java.math.BigDecimal;
import java.util.UUID;

@Builder
@Setter @Getter
@NoArgsConstructor
@AllArgsConstructor
@Entity @Table(name = "users")
public class UserEntity {
    @Id @UuidGenerator(style = UuidGenerator.Style.VERSION_7)
    private UUID id;
    @Column(unique = true, nullable = false, length = 24)
    private String username;
    @Column(nullable = false, length = 16)
    private String password;
    @Column(nullable = false, length = 16)
    private String name;
    @Builder.Default
    @Column(nullable = false)
    private BigDecimal balance = BigDecimal.ZERO;
    @Version
    @Column(nullable = false)
    private Integer version;
}
