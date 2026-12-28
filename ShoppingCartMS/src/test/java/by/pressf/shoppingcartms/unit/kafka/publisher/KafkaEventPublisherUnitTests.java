package by.pressf.shoppingcartms.unit.kafka.publisher;

import by.pressf.core.dto.orchestration.events.cart.CreateOrderShoppingCart;
import by.pressf.shoppingcartms.kafka.publisher.KafkaEventPublisher;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.core.env.Environment;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.nio.charset.StandardCharsets;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
public class KafkaEventPublisherUnitTests {
    private static final String R_ORDER_W_CART_TOPIC = "r-order-w-cart-events";

    private @Mock Environment env;
    private @Mock KafkaTemplate<String, Object> kafkaTemplate;
    private @InjectMocks KafkaEventPublisher publisher;

    @Test @SuppressWarnings("unchecked")
    void sendMessageCreateOrderShoppingCart_Success_SendsRecordWithUuidV7Header() {
        // Arrange
        String cartId = UUID.randomUUID().toString();
        CreateOrderShoppingCart event = new CreateOrderShoppingCart(
                UUID.randomUUID(), "user@pressf.by", UUID.randomUUID(), 3
        );
        CompletableFuture<SendResult<String, Object>> future =
                CompletableFuture.completedFuture(mock(SendResult.class));

        when(env.getRequiredProperty("r-order-w-cart.topic.name")).thenReturn(R_ORDER_W_CART_TOPIC);
        when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(future);

        // Act
        assertDoesNotThrow(() -> publisher.sendMessageCreateOrderShoppingCart(cartId, event));

        // Assert
        ArgumentCaptor<ProducerRecord<String, Object>> recordCaptor =
                ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafkaTemplate, times(1)).send(recordCaptor.capture());

        ProducerRecord<String, Object> sentRecord = recordCaptor.getValue();
        assertThat(sentRecord.topic()).isEqualTo(R_ORDER_W_CART_TOPIC);
        assertThat(sentRecord.key()).isEqualTo(cartId);
        assertThat(sentRecord.value()).isEqualTo(event);

        Header messageIdHeader = sentRecord.headers().lastHeader("message_id");
        assertThat(messageIdHeader).isNotNull();
        UUID parsedMessageId = UUID.fromString(new String(messageIdHeader.value(), StandardCharsets.UTF_8));
        assertThat(parsedMessageId.version()).isEqualTo(7);
    }

    @Test @SuppressWarnings("unchecked")
    void sendMessageCreateOrderShoppingCart_ExecutionException_ThrowsKafkaExceptionWithOriginalCause() {
        // Arrange
        String cartId = UUID.randomUUID().toString();
        CreateOrderShoppingCart event = new CreateOrderShoppingCart(
                UUID.randomUUID(), "user@pressf.by", UUID.randomUUID(), 3
        );
        RuntimeException rootCause = new RuntimeException("Broker unavailable");
        CompletableFuture<SendResult<String, Object>> failedFuture = CompletableFuture.failedFuture(rootCause);

        when(env.getRequiredProperty("r-order-w-cart.topic.name")).thenReturn(R_ORDER_W_CART_TOPIC);
        when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(failedFuture);

        // Act & Assert
        KafkaException ex = assertThrows(KafkaException.class,
                () -> publisher.sendMessageCreateOrderShoppingCart(cartId, event));

        assertThat(ex.getCause()).isSameAs(rootCause);
        verify(kafkaTemplate, times(1)).send(any(ProducerRecord.class));
    }

    @Test @SuppressWarnings("unchecked")
    void sendMessageCreateOrderShoppingCart_InterruptedException_RestoresInterruptFlagAndThrowsKafkaException() throws Exception {
        // Arrange
        String cartId = UUID.randomUUID().toString();
        CreateOrderShoppingCart event = new CreateOrderShoppingCart(
                UUID.randomUUID(), "user@pressf.by", UUID.randomUUID(), 3
        );
        CompletableFuture<SendResult<String, Object>> interruptedFuture = mock(CompletableFuture.class);
        when(interruptedFuture.get()).thenThrow(new InterruptedException("Thread interrupted"));

        when(env.getRequiredProperty("r-order-w-cart.topic.name")).thenReturn(R_ORDER_W_CART_TOPIC);
        when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(interruptedFuture);

        // Act & Assert
        KafkaException ex = assertThrows(KafkaException.class,
                () -> publisher.sendMessageCreateOrderShoppingCart(cartId, event));

        assertThat(ex.getCause()).isInstanceOf(InterruptedException.class);
        assertThat(Thread.interrupted()).isTrue();
        verify(kafkaTemplate, times(1)).send(any(ProducerRecord.class));
    }
}
