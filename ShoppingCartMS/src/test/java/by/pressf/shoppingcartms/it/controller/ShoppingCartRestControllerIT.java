package by.pressf.shoppingcartms.it.controller;

import by.pressf.core.dto.orchestration.events.cart.CreateOrderShoppingCart;
import by.pressf.shoppingcartms.dao.entity.CartEntity;
import by.pressf.shoppingcartms.dto.incoming.BuyProductRequest;
import by.pressf.shoppingcartms.dto.incoming.CreateCartRequest;
import by.pressf.shoppingcartms.dto.incoming.QuantityChangeCart;
import by.pressf.shoppingcartms.dto.internal.CartInfo;
import by.pressf.shoppingcartms.it.config.BaseIT;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MvcResult;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Objects;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

public class ShoppingCartRestControllerIT extends BaseIT {
    @BeforeEach
    void setUp() {
        kafkaCollector.clear();
        shoppingCartRepository.deleteAll();
    }

    @Test
    void should_ReturnOnlyUserCartItems_When_UserHasItemsInCart() throws Exception {
        // Arrange
        UUID userId = UUID.randomUUID();
        CartEntity firstItem = shoppingCartRepository.save(CartEntity.builder()
                .userId(userId)
                .productId(UUID.randomUUID())
                .quantity(2)
                .build());
        CartEntity secondItem = shoppingCartRepository.save(CartEntity.builder()
                .userId(userId)
                .productId(UUID.randomUUID())
                .quantity(4)
                .build());
        shoppingCartRepository.save(CartEntity.builder()
                .userId(UUID.randomUUID())
                .productId(UUID.randomUUID())
                .quantity(1)
                .build());

        // Act
        MvcResult result = mockMvc.perform(get("/api/v1/cart/{userId}", userId))
                .andExpectAll(
                        status().isOk(),
                        content().contentType(MediaType.APPLICATION_JSON)
                )
                .andReturn();

        // Assert
        CartInfo[] returnedCarts = mapper.readValue(
                result.getResponse().getContentAsString(),
                CartInfo[].class
        );
        assertThat(returnedCarts).containsExactlyInAnyOrder(
                new CartInfo(firstItem.getId(), firstItem.getUserId(), firstItem.getProductId(), firstItem.getQuantity()),
                new CartInfo(secondItem.getId(), secondItem.getUserId(), secondItem.getProductId(), secondItem.getQuantity())
        );
    }

    @Test
    void should_ReturnEmptyList_When_UserHasNoItemsInCart() throws Exception {
        // Arrange
        shoppingCartRepository.save(CartEntity.builder()
                .userId(UUID.randomUUID())
                .productId(UUID.randomUUID())
                .quantity(1)
                .build());

        // Act & Assert
        mockMvc.perform(get("/api/v1/cart/{userId}", UUID.randomUUID()))
                .andExpectAll(
                        status().isOk(),
                        content().contentType(MediaType.APPLICATION_JSON),
                        jsonPath("$").isArray(),
                        jsonPath("$.length()").value(0)
                );
    }

    @Test
    void should_CreateCartItem_When_CreateCartRequestIsValid() throws Exception {
        // Arrange
        CreateCartRequest request = new CreateCartRequest(
                UUID.randomUUID(),
                UUID.randomUUID(),
                3
        );

        // Act
        MvcResult result = mockMvc.perform(post("/api/v1/cart")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(mapper.writeValueAsString(request)))
                .andExpectAll(
                        status().isCreated(),
                        content().contentType(MediaType.APPLICATION_JSON),
                        jsonPath("$.id").exists(),
                        jsonPath("$.userId").value(request.userId().toString()),
                        jsonPath("$.productId").value(request.productId().toString()),
                        jsonPath("$.quantity").value(3)
                )
                .andReturn();

        // Assert
        String jsonResponse = result.getResponse().getContentAsString();
        UUID cartId = UUID.fromString(mapper.readTree(jsonResponse).get("id").asString());

        CartEntity savedCart = shoppingCartRepository.findById(cartId)
                .orElseThrow(() -> new AssertionError("Элемент корзины не был сохранен в БД"));
        assertThat(savedCart.getId().version()).isEqualTo(7);
        assertThat(savedCart.getUserId()).isEqualTo(request.userId());
        assertThat(savedCart.getProductId()).isEqualTo(request.productId());
        assertThat(savedCart.getQuantity()).isEqualTo(request.quantity());
    }

    @Test
    void should_ReturnBadRequest_When_ProductAlreadyInCart() throws Exception {
        // Arrange
        UUID userId = UUID.randomUUID();
        UUID productId = UUID.randomUUID();
        CartEntity existingCart = shoppingCartRepository.save(CartEntity.builder()
                .userId(userId)
                .productId(productId)
                .quantity(1)
                .build());

        CreateCartRequest duplicateRequest = new CreateCartRequest(userId, productId, 2);

        // Act & Assert
        mockMvc.perform(post("/api/v1/cart")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(mapper.writeValueAsString(duplicateRequest)))
                .andExpectAll(
                        status().isBadRequest(),
                        content().contentType(MediaType.APPLICATION_JSON),
                        jsonPath("$.message")
                                .value("This product is already in the shopping cart. You can't add the same product twice.")
                );

        assertThat(shoppingCartRepository.count()).isEqualTo(1);
        CartEntity unchangedCart = shoppingCartRepository.findById(existingCart.getId())
                .orElseThrow(() -> new AssertionError("Элемент корзины не найден в БД"));
        assertThat(unchangedCart.getQuantity()).isEqualTo(1);
    }

    @Test
    void should_PlaceOrderPublishEventAndDeleteCartItem_When_CartItemExists() throws Exception {
        // Arrange
        CartEntity cart = shoppingCartRepository.save(CartEntity.builder()
                .userId(UUID.randomUUID())
                .productId(UUID.randomUUID())
                .quantity(5)
                .build());

        BuyProductRequest request = new BuyProductRequest(cart.getId(), "developer@pressf.by");
        String topic = env.getRequiredProperty("r-order-w-cart.topic.name");

        // Act
        mockMvc.perform(post("/api/v1/cart/buy")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(mapper.writeValueAsString(request)))
                .andExpect(status().isNoContent());

        ConsumerRecord<String, String> record = await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(topic, cart.getId().toString()),
                        Objects::nonNull
                );

        // Assert
        assertThat(shoppingCartRepository.findById(cart.getId())).isEmpty();

        assertThat(record.key()).isEqualTo(cart.getId().toString());
        assertThat(record.value()).isNotNull();
        assertThat(record.headers().lastHeader("message_id")).isNotNull();
        UUID messageId = UUID.fromString(
                new String(record.headers().lastHeader("message_id").value(), StandardCharsets.UTF_8)
        );
        assertThat(messageId.version()).isEqualTo(7);
        assertThat(record.headers().lastHeader("__TypeId__")).isNotNull();
        assertThat(new String(record.headers().lastHeader("__TypeId__").value(), StandardCharsets.UTF_8))
                .isEqualTo(CreateOrderShoppingCart.class.getName());

        CreateOrderShoppingCart event = mapper.readValue(record.value(), CreateOrderShoppingCart.class);
        assertThat(event.userId()).isEqualTo(cart.getUserId());
        assertThat(event.username()).isEqualTo(request.username());
        assertThat(event.productId()).isEqualTo(cart.getProductId());
        assertThat(event.quantity()).isEqualTo(cart.getQuantity());
    }

    @Test
    void should_ReturnNotFoundAndNotPublishEvent_When_CartItemDoesNotExistOnCheckout() throws Exception {
        // Arrange
        BuyProductRequest request = new BuyProductRequest(UUID.randomUUID(), "developer@pressf.by");
        String topic = env.getRequiredProperty("r-order-w-cart.topic.name");

        // Act & Assert
        mockMvc.perform(post("/api/v1/cart/buy")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(mapper.writeValueAsString(request)))
                .andExpectAll(
                        status().isNotFound(),
                        content().contentType(MediaType.APPLICATION_JSON),
                        jsonPath("$.message").value("Cart item with id " + request.id() + " not found")
                );

        await()
                .during(Duration.ofSeconds(2))
                .atMost(Duration.ofSeconds(3))
                .pollInterval(Duration.ofMillis(100))
                .untilAsserted(() ->
                        assertThat(kafkaCollector.find(topic, request.id().toString())).isNull()
                );
    }

    @Test
    void should_UpdateQuantity_When_QuantityChangeIsValid() throws Exception {
        // Arrange
        CartEntity cart = shoppingCartRepository.save(CartEntity.builder()
                .userId(UUID.randomUUID())
                .productId(UUID.randomUUID())
                .quantity(3)
                .build());

        QuantityChangeCart request = new QuantityChangeCart(cart.getId(), 1);

        // Act
        mockMvc.perform(patch("/api/v1/cart")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(mapper.writeValueAsString(request)))
                .andExpectAll(
                        status().isOk(),
                        content().contentType(MediaType.APPLICATION_JSON),
                        jsonPath("$.id").value(cart.getId().toString()),
                        jsonPath("$.userId").value(cart.getUserId().toString()),
                        jsonPath("$.productId").value(cart.getProductId().toString()),
                        jsonPath("$.quantity").value(4)
                );

        // Assert
        CartEntity updatedCart = shoppingCartRepository.findById(cart.getId())
                .orElseThrow(() -> new AssertionError("Элемент корзины не найден в БД"));
        assertThat(updatedCart.getQuantity()).isEqualTo(4);
    }

    @Test
    void should_ReturnNotFound_When_CartItemToUpdateDoesNotExist() throws Exception {
        // Arrange
        QuantityChangeCart request = new QuantityChangeCart(UUID.randomUUID(), 1);

        // Act & Assert
        mockMvc.perform(patch("/api/v1/cart")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(mapper.writeValueAsString(request)))
                .andExpectAll(
                        status().isNotFound(),
                        content().contentType(MediaType.APPLICATION_JSON),
                        jsonPath("$.message").value("Cart item with id " + request.id() + " not found")
                );
    }

    @Test
    void should_ReturnBadRequest_When_UpdatedQuantityBecomesLessThanOne() throws Exception {
        // Arrange
        CartEntity cart = shoppingCartRepository.save(CartEntity.builder()
                .userId(UUID.randomUUID())
                .productId(UUID.randomUUID())
                .quantity(1)
                .build());

        QuantityChangeCart request = new QuantityChangeCart(cart.getId(), -1);

        // Act & Assert
        mockMvc.perform(patch("/api/v1/cart")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(mapper.writeValueAsString(request)))
                .andExpectAll(
                        status().isBadRequest(),
                        content().contentType(MediaType.APPLICATION_JSON),
                        jsonPath("$.message")
                                .value("Quantity cannot be less than 1. Use DELETE to remove item.")
                );

        CartEntity unchangedCart = shoppingCartRepository.findById(cart.getId())
                .orElseThrow(() -> new AssertionError("Элемент корзины не найден в БД"));
        assertThat(unchangedCart.getQuantity()).isEqualTo(1);
    }

    @Test
    void should_RemoveItemFromCart_When_CartItemExists() throws Exception {
        // Arrange
        CartEntity cart = shoppingCartRepository.save(CartEntity.builder()
                .userId(UUID.randomUUID())
                .productId(UUID.randomUUID())
                .quantity(2)
                .build());

        // Act
        mockMvc.perform(delete("/api/v1/cart/{id}", cart.getId()))
                .andExpect(status().isNoContent());

        // Assert
        assertThat(shoppingCartRepository.findById(cart.getId())).isEmpty();
    }

    @Test
    void should_ReturnNotFound_When_CartItemDoesNotExistOnDelete() throws Exception {
        // Arrange
        UUID nonExistentId = UUID.randomUUID();

        // Act & Assert
        mockMvc.perform(delete("/api/v1/cart/{id}", nonExistentId))
                .andExpectAll(
                        status().isNotFound(),
                        content().contentType(MediaType.APPLICATION_JSON),
                        jsonPath("$.message").value("Cart item with id " + nonExistentId + " not found")
                );
    }
}
