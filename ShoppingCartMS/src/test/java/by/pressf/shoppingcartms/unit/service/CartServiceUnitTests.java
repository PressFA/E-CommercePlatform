package by.pressf.shoppingcartms.unit.service;

import by.pressf.core.dto.orchestration.events.cart.CreateOrderShoppingCart;
import by.pressf.core.exceptions.AppError;
import by.pressf.shoppingcartms.dao.entity.CartEntity;
import by.pressf.shoppingcartms.dao.repository.ShoppingCartRepository;
import by.pressf.shoppingcartms.dto.incoming.BuyProductRequest;
import by.pressf.shoppingcartms.dto.incoming.CreateCartRequest;
import by.pressf.shoppingcartms.dto.incoming.QuantityChangeCart;
import by.pressf.shoppingcartms.dto.internal.CartInfo;
import by.pressf.shoppingcartms.kafka.publisher.KafkaEventPublisher;
import by.pressf.shoppingcartms.service.ShoppingCartService;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.DataAccessException;
import org.springframework.kafka.KafkaException;

import java.util.Optional;
import java.util.UUID;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class CartServiceUnitTests {
    private @Mock KafkaEventPublisher kafkaEventPublisher;
    private @Mock ShoppingCartRepository shoppingCartRepository;
    private @InjectMocks ShoppingCartService cartService;

    @ParameterizedTest @MethodSource("createCart")
    void createCart_ProductAlreadyInCart_ThrowsAppError(CreateCartRequest cartRequest) {
        // Arrange
        when(shoppingCartRepository.findByUserIdAndProductId(any(UUID.class), any(UUID.class)))
                .thenReturn(Optional.of(mock(CartEntity.class)));

        // Act & Assert
        assertThrows(AppError.class,
                () -> cartService.createCart(cartRequest));

        verify(shoppingCartRepository, times(1))
                .findByUserIdAndProductId(any(UUID.class), any(UUID.class));
        verify(shoppingCartRepository, never()).save(any(CartEntity.class));
    }

    @ParameterizedTest @MethodSource("createCart")
    void createCart_ValidRequest_ReturnsCartInfo(CreateCartRequest cartRequest) {
        // Arrange
        when(shoppingCartRepository.findByUserIdAndProductId(any(UUID.class), any(UUID.class)))
                .thenReturn(Optional.empty());
        doAnswer(invocation -> {
            CartEntity entity = invocation.getArgument(0);
            entity.setId(UUID.randomUUID());
            return entity;
        }).when(shoppingCartRepository).save(any(CartEntity.class));

        // Act
        CartInfo result = cartService.createCart(cartRequest);

        // Assert
        assertThat(result).isNotNull();
        assertThat(result.id()).isNotNull();
        assertThat(result.userId()).isEqualTo(cartRequest.userId());
        assertThat(result.productId()).isEqualTo(cartRequest.productId());
        assertThat(result.quantity()).isEqualTo(cartRequest.quantity());

        verify(shoppingCartRepository, times(1))
                .findByUserIdAndProductId(any(UUID.class), any(UUID.class));
        verify(shoppingCartRepository, times(1)).save(any(CartEntity.class));
    }

    private static Stream<Arguments> createCart() {
        return Stream.of(
                Arguments.of(new CreateCartRequest(UUID.randomUUID(), UUID.randomUUID(), 10))
        );
    }

    @ParameterizedTest @MethodSource("updateQuantity")
    void updateQuantity_ItemNotFound_ThrowsAppError(QuantityChangeCart changeCart) {
        // Arrange
        when(shoppingCartRepository.findById(any(UUID.class)))
                .thenReturn(Optional.empty());

        // Act & Assert
        assertThrows(AppError.class,
                () -> cartService.updateQuantity(changeCart));

        verify(shoppingCartRepository, times(1)).findById(any(UUID.class));
        verify(shoppingCartRepository, never()).save(any(CartEntity.class));
    }

    @ParameterizedTest @MethodSource("updateQuantity")
    void updateQuantity_ResultingQuantityIsZeroOrLess_ThrowsAppError(QuantityChangeCart changeCart) {
        // Arrange
        CartEntity cartEntity = CartEntity.builder()
                .id(changeCart.id())
                .userId(UUID.randomUUID())
                .productId(UUID.randomUUID())
                .quantity(1)
                .build();

        when(shoppingCartRepository.findById(any(UUID.class)))
                .thenReturn(Optional.of(cartEntity));

        // Act & Assert
        assertThrows(AppError.class,
                () -> cartService.updateQuantity(changeCart));

        verify(shoppingCartRepository, times(1)).findById(any(UUID.class));
        verify(shoppingCartRepository, never()).save(any(CartEntity.class));
    }

    @ParameterizedTest @MethodSource("updateQuantity")
    void updateQuantity_ValidRequest_UpdatesAndReturnsInfo(QuantityChangeCart changeCart) {
        // Arrange
        CartEntity cartEntity = CartEntity.builder()
                .id(changeCart.id())
                .userId(UUID.randomUUID())
                .productId(UUID.randomUUID())
                .quantity(2)
                .build();

        when(shoppingCartRepository.findById(any(UUID.class)))
                .thenReturn(Optional.of(cartEntity));
        when(shoppingCartRepository.save(any(CartEntity.class)))
                .thenReturn(cartEntity);

        // Act
        CartInfo result = cartService.updateQuantity(changeCart);

        // Assert
        assertThat(result).isNotNull();
        assertThat(result.id()).isEqualTo(cartEntity.getId());
        assertThat(result.userId()).isEqualTo(cartEntity.getUserId());
        assertThat(result.productId()).isEqualTo(cartEntity.getProductId());
        assertThat(result.quantity()).isEqualTo(1);
    }

    private static Stream<Arguments> updateQuantity() {
        return Stream.of(
                Arguments.of(new QuantityChangeCart(UUID.randomUUID(), -1))
        );
    }

    @Test
    void removeItemFromCart_ItemNotFound_ThrowsAppError() {
        // Arrange
        when(shoppingCartRepository.findById(any(UUID.class)))
                .thenReturn(Optional.empty());

        // Act & Assert
        assertThrows(AppError.class,
                () -> cartService.removeItemFromCart(UUID.randomUUID()));

        verify(shoppingCartRepository, times(1)).findById(any(UUID.class));
        verify(shoppingCartRepository, never()).delete(any(CartEntity.class));
    }

    @Test
    void removeItemFromCart_ValidId_DeletesItem() {
        // Arrange
        when(shoppingCartRepository.findById(any(UUID.class)))
                .thenReturn(Optional.of(mock(CartEntity.class)));

        // Act
        cartService.removeItemFromCart(UUID.randomUUID());

        // Assert
        verify(shoppingCartRepository, times(1)).findById(any(UUID.class));
        verify(shoppingCartRepository, times(1)).delete(any(CartEntity.class));
    }

    @Test
    void createOrderFromShoppingCart_CartNotFound_ThrowsAppError() {
        // Arrange
        BuyProductRequest buyProductRequest = new BuyProductRequest(UUID.randomUUID(), "test@gmail.com");

        when(shoppingCartRepository.findById(any(UUID.class)))
                .thenReturn(Optional.empty());

        // Act & Assert
        assertThrows(AppError.class,
                () -> cartService.createOrderFromShoppingCart(buyProductRequest));

        verify(shoppingCartRepository, times(1)).findById(any(UUID.class));
        verifyNoInteractions(kafkaEventPublisher);
        verify(shoppingCartRepository, never()).deleteById(any(UUID.class));
    }

    @ParameterizedTest @MethodSource("createOrderFromShoppingCart")
    void createOrderFromShoppingCart_KafkaPublisherFails_PropagatesExceptionAndDoesNotDeleteCart(
            BuyProductRequest request, CartEntity cartEntity) {
        // Arrange
        when(shoppingCartRepository.findById(any(UUID.class)))
                .thenReturn(Optional.of(cartEntity));
        doThrow(mock(KafkaException.class)).when(kafkaEventPublisher)
                .sendMessageCreateOrderShoppingCart(anyString(), any(CreateOrderShoppingCart.class));

        // Act & Assert
        assertThrows(KafkaException.class,
                () -> cartService.createOrderFromShoppingCart(request));

        verify(shoppingCartRepository, times(1)).findById(any(UUID.class));
        verify(kafkaEventPublisher, times(1))
                .sendMessageCreateOrderShoppingCart(anyString(), any(CreateOrderShoppingCart.class));
        verify(shoppingCartRepository, never()).deleteById(any(UUID.class));
    }

    @ParameterizedTest @MethodSource("createOrderFromShoppingCart")
    void createOrderFromShoppingCart_RepositoryDeleteFails_SwallowsDataAccessException(
            BuyProductRequest request, CartEntity cartEntity) {
        // Arrange
        when(shoppingCartRepository.findById(any(UUID.class)))
                .thenReturn(Optional.of(cartEntity));
        doNothing().when(kafkaEventPublisher)
                .sendMessageCreateOrderShoppingCart(anyString(), any(CreateOrderShoppingCart.class));
        doThrow(mock(DataAccessException.class)).when(shoppingCartRepository)
                .deleteById(cartEntity.getId());

        // Act & Assert
        assertDoesNotThrow(() -> cartService.createOrderFromShoppingCart(request));

        verify(shoppingCartRepository, times(1)).findById(any(UUID.class));
        verify(kafkaEventPublisher, times(1))
                .sendMessageCreateOrderShoppingCart(anyString(), any(CreateOrderShoppingCart.class));
        verify(shoppingCartRepository, times(1)).deleteById(cartEntity.getId());
    }

    @ParameterizedTest @MethodSource("createOrderFromShoppingCart")
    void createOrderFromShoppingCart_ValidRequest_SendsEventAndDeletesCart(
            BuyProductRequest request, CartEntity cartEntity) {
        // Arrange
        when(shoppingCartRepository.findById(any(UUID.class))).thenReturn(Optional.of(cartEntity));
        doNothing().when(kafkaEventPublisher)
                .sendMessageCreateOrderShoppingCart(anyString(), any(CreateOrderShoppingCart.class));
        doNothing().when(shoppingCartRepository).deleteById(cartEntity.getId());

        // Act
        cartService.createOrderFromShoppingCart(request);

        // Assert
        ArgumentCaptor<CreateOrderShoppingCart> eventCaptor =
                ArgumentCaptor.forClass(CreateOrderShoppingCart.class);
        InOrder inOrder = inOrder(kafkaEventPublisher, shoppingCartRepository);
        inOrder.verify(kafkaEventPublisher, times(1))
                .sendMessageCreateOrderShoppingCart(eq(cartEntity.getId().toString()), eventCaptor.capture());
        inOrder.verify(shoppingCartRepository, times(1)).deleteById(cartEntity.getId());

        CreateOrderShoppingCart sentEvent = eventCaptor.getValue();
        assertThat(sentEvent.userId()).isEqualTo(cartEntity.getUserId());
        assertThat(sentEvent.username()).isEqualTo(request.username());
        assertThat(sentEvent.productId()).isEqualTo(cartEntity.getProductId());
        assertThat(sentEvent.quantity()).isEqualTo(cartEntity.getQuantity());
    }

    private static Stream<Arguments> createOrderFromShoppingCart() {
        return Stream.of(
                Arguments.of(new BuyProductRequest(UUID.randomUUID(), "test@gmail.com"),
                        CartEntity.builder().id(UUID.randomUUID()).userId(UUID.randomUUID())
                                .productId(UUID.randomUUID()).quantity(5).build())
        );
    }
}
