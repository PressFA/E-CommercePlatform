package by.pressf.emailnotificationms.dao.repository;

import by.pressf.emailnotificationms.dao.entity.EventEntity;
import org.jspecify.annotations.NullMarked;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.util.UUID;

@NullMarked @Repository
public interface EventRepository extends JpaRepository<EventEntity, UUID> {
    @Modifying
    @Query(
            value = "INSERT INTO processed_messages (message_id) VALUES (:messageId) ON CONFLICT DO NOTHING",
            nativeQuery = true
    )
    int insertIfNotExists(@Param("messageId") UUID messageId);
}
