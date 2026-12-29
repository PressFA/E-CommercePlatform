package by.pressf.orderms.dao.repository;

import by.pressf.orderms.dao.entity.OutboxEntity;
import org.jspecify.annotations.NullMarked;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

@NullMarked @Repository
public interface OutboxRepository extends JpaRepository<OutboxEntity, Long> { }
