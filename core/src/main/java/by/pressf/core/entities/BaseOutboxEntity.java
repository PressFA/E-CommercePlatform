package by.pressf.core.entities;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import lombok.experimental.SuperBuilder;

import java.util.UUID;

@SuperBuilder
@Getter @Setter
@MappedSuperclass
@NoArgsConstructor
@AllArgsConstructor
public abstract class BaseOutboxEntity {
    @Id @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;
    @Column(nullable = false, updatable = false, length = 64)
    private String topic;
    @Column(name = "message_key", nullable = false, updatable = false)
    private UUID messageKey;
    @Column(nullable = false, updatable = false, columnDefinition = "TEXT")
    private String payload;
    @Column(name = "type_id", nullable = false, updatable = false)
    private String typeId;
    @Column(name = "message_id", nullable = false, updatable = false)
    private UUID messageId;
}
