package by.pressf.productms.dao.entity;

import by.pressf.core.entities.BaseOutboxEntity;
import jakarta.persistence.Entity;
import jakarta.persistence.Table;
import lombok.NoArgsConstructor;
import lombok.experimental.SuperBuilder;

@SuperBuilder
@NoArgsConstructor
@Entity @Table(name = "outbox")
public class OutboxEntity extends BaseOutboxEntity { }
