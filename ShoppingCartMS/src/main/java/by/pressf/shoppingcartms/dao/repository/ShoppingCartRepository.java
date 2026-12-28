package by.pressf.shoppingcartms.dao.repository;

import by.pressf.shoppingcartms.dao.entity.CartEntity;
import by.pressf.shoppingcartms.dto.internal.CartInfo;
import org.jspecify.annotations.NullMarked;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

@NullMarked @Repository
public interface ShoppingCartRepository extends JpaRepository<CartEntity, UUID> {
    List<CartInfo> findAllByUserId(UUID userId);

    Optional<CartEntity> findByUserIdAndProductId(UUID userId, UUID productId);
}
