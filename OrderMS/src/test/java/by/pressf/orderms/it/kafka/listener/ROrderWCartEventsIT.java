package by.pressf.orderms.it.kafka.listener;

import by.pressf.core.dto.orchestration.events.cart.CreateOrderShoppingCart;
import by.pressf.core.dto.orchestration.events.order.OrderCreatedEvent;
import by.pressf.orderms.dao.entity.OrderEntity;
import by.pressf.orderms.dao.entity.status.OrderStatus;
import by.pressf.orderms.it.config.BaseIT;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.*;

public class ROrderWCartEventsIT extends BaseIT {
    @BeforeEach
    void setUp() {
        reset(orderRepository, orderHistoryRepository);
        kafkaCollector.clear();
        eventRepository.deleteAll();
        orderHistoryRepository.deleteAll();
        orderRepository.deleteAll();
    }

    @Test
    void should_CreateOrderAndPublishCreatedEvent_When_EventIsValid() {
        // Arrange
        UUID messageId = UUID.randomUUID();
        CreateOrderShoppingCart event = new CreateOrderShoppingCart(
                UUID.randomUUID(),
                "Danny_Black",
                UUID.randomUUID(),
                2
        );

        String rOrderWCartTopic = env.getRequiredProperty("r-order-w-cart.topic.name");
        String successfulEventsTopic = env.getRequiredProperty("successful-events.topic.name");
        String dltTopic = env.getRequiredProperty("order.dlt.name");

        // Act
        sendMessage(rOrderWCartTopic, event.userId().toString(), event, messageId);

        OrderEntity savedOrder = await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> orderRepository.findAll().stream()
                                .filter(o -> event.userId().equals(o.getUserId()))
                                .findFirst(),
                        Optional::isPresent
                )
                .orElseThrow();

        ConsumerRecord<String, String> record = await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(successfulEventsTopic, savedOrder.getId().toString()),
                        Objects::nonNull
                );

        // Assert
        assertThat(savedOrder.getId().version()).isEqualTo(7);
        assertThat(savedOrder.getUserId()).isEqualTo(event.userId());
        assertThat(savedOrder.getProductId()).isEqualTo(event.productId());
        assertThat(savedOrder.getQuantity()).isEqualTo(event.quantity());
        assertThat(savedOrder.getStatus()).isEqualTo(OrderStatus.CREATED);

        assertThat(record.key()).isEqualTo(savedOrder.getId().toString());
        assertThat(record.value()).isNotNull();
        assertThat(record.headers().lastHeader("message_id")).isNotNull();
        assertThat(record.headers().lastHeader("__TypeId__")).isNotNull();
        assertThat(new String(record.headers().lastHeader("__TypeId__").value(), StandardCharsets.UTF_8))
                .isEqualTo(OrderCreatedEvent.class.getName());

        OrderCreatedEvent publishedEvent = mapper.readValue(record.value(), OrderCreatedEvent.class);
        assertThat(publishedEvent.orderId()).isEqualTo(savedOrder.getId());
        assertThat(publishedEvent.userId()).isEqualTo(event.userId());
        assertThat(publishedEvent.username()).isEqualTo(event.username());
        assertThat(publishedEvent.productId()).isEqualTo(event.productId());
        assertThat(publishedEvent.quantity()).isEqualTo(event.quantity());

        assertThat(eventRepository.existsById(messageId)).isTrue();
        assertThat(kafkaCollector.find(dltTopic, event.userId().toString())).isNull();
    }

    @Test
    void should_IgnoreDuplicateMessage_When_SameEventSentTwice() {
        // Arrange
        UUID messageId = UUID.randomUUID();
        CreateOrderShoppingCart event = new CreateOrderShoppingCart(
                UUID.randomUUID(),
                "Danny_Black",
                UUID.randomUUID(),
                5
        );

        String rOrderWCartTopic = env.getRequiredProperty("r-order-w-cart.topic.name");
        String successfulEventsTopic = env.getRequiredProperty("successful-events.topic.name");
        String dltTopic = env.getRequiredProperty("order.dlt.name");

        // Act
        sendMessage(rOrderWCartTopic, event.userId().toString(), event, messageId);
        OrderEntity savedOrder = await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> orderRepository.findAll().stream()
                                .filter(o -> event.userId().equals(o.getUserId()))
                                .findFirst(),
                        Optional::isPresent
                )
                .orElseThrow();
        await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(successfulEventsTopic, savedOrder.getId().toString()),
                        Objects::nonNull
                );

        sendMessage(rOrderWCartTopic, event.userId().toString(), event, messageId);

        // Assert
        await()
                .during(Duration.ofSeconds(3))
                .atMost(Duration.ofSeconds(4))
                .pollInterval(Duration.ofMillis(100))
                .untilAsserted(() -> {
                    assertThat(orderRepository.findAll().stream()
                            .filter(o -> event.userId().equals(o.getUserId()))
                            .toList()).hasSize(1);
                    assertThat(kafkaCollector.findAll(successfulEventsTopic, savedOrder.getId().toString())).hasSize(1);
                    assertThat(kafkaCollector.find(dltTopic, event.userId().toString())).isNull();
                });
    }

    @Test
    void should_PublishToDltWithoutRetries_When_DataAccessExceptionOccurs() {
        // Arrange
        UUID messageId = UUID.randomUUID();
        CreateOrderShoppingCart event = new CreateOrderShoppingCart(
                UUID.randomUUID(),
                "Danny_Black",
                UUID.randomUUID(),
                1
        );

        doThrow(new DataAccessResourceFailureException("!!!database error!!!"))
                .when(orderRepository)
                .save(argThat(o -> event.userId().equals(o.getUserId())));

        String rOrderWCartTopic = env.getRequiredProperty("r-order-w-cart.topic.name");
        String successfulEventsTopic = env.getRequiredProperty("successful-events.topic.name");
        String dltTopic = env.getRequiredProperty("order.dlt.name");

        // Act
        sendMessage(rOrderWCartTopic, event.userId().toString(), event, messageId);

        ConsumerRecord<String, String> dltRecord = await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(dltTopic, event.userId().toString()),
                        Objects::nonNull
                );

        // Assert
        verify(orderRepository, times(1)).save(argThat(o -> event.userId().equals(o.getUserId())));

        assertThat(dltRecord.key()).isEqualTo(event.userId().toString());
        assertThat(dltRecord.value()).isNotNull();
        assertThat(dltRecord.headers().lastHeader("message_id")).isNotNull();
        assertThat(new String(dltRecord.headers().lastHeader("message_id").value(), StandardCharsets.UTF_8))
                .isEqualTo(messageId.toString());

        CreateOrderShoppingCart dltEvent = mapper.readValue(dltRecord.value(), CreateOrderShoppingCart.class);
        assertThat(dltEvent.userId()).isEqualTo(event.userId());
        assertThat(dltEvent.username()).isEqualTo(event.username());
        assertThat(dltEvent.productId()).isEqualTo(event.productId());
        assertThat(dltEvent.quantity()).isEqualTo(event.quantity());

        assertThat(orderRepository.findAll()).isEmpty();
        assertThat(kafkaCollector.findAll(successfulEventsTopic)).isEmpty();
        assertThat(eventRepository.existsById(messageId)).isFalse();
    }
}
