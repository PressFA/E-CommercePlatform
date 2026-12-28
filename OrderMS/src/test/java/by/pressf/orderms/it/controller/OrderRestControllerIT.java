package by.pressf.orderms.it.controller;

import by.pressf.core.dto.orchestration.events.order.OrderCreatedEvent;
import by.pressf.orderms.dao.entity.OrderEntity;
import by.pressf.orderms.dao.entity.status.OrderStatus;
import by.pressf.orderms.dto.incoming.CreateOrderRequest;
import by.pressf.orderms.it.config.BaseIT;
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
import static org.mockito.Mockito.reset;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

public class OrderRestControllerIT extends BaseIT {
    @BeforeEach
    void setUp() {
        reset(orderRepository, orderHistoryRepository);
        kafkaCollector.clear();
        eventRepository.deleteAll();
        orderHistoryRepository.deleteAll();
        orderRepository.deleteAll();
    }

    @Test
    void should_CreateOrderAndPublishEvent_When_RequestIsValid() throws Exception {
        // Arrange
        CreateOrderRequest request = new CreateOrderRequest(
                UUID.randomUUID(),
                "danny.black@example.com",
                UUID.randomUUID(),
                3
        );
        String successfulEventsTopic = env.getRequiredProperty("successful-events.topic.name");

        // Act
        MvcResult result = mockMvc.perform(post("/api/v1/order")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(mapper.writeValueAsString(request)))
                .andExpectAll(
                        status().isCreated(),
                        content().contentType(MediaType.APPLICATION_JSON),
                        jsonPath("$.orderId").exists()
                )
                .andReturn();

        String jsonResponse = result.getResponse().getContentAsString();
        String orderIdStr = mapper.readTree(jsonResponse).get("orderId").asString();
        UUID orderId = UUID.fromString(orderIdStr);

        ConsumerRecord<String, String> record = await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(successfulEventsTopic, orderId.toString()),
                        Objects::nonNull
                );

        // Assert
        OrderEntity savedOrder = orderRepository.findById(orderId)
                .orElseThrow(() -> new AssertionError("Заказ не был сохранен в БД"));
        assertThat(savedOrder.getId().version()).isEqualTo(7);
        assertThat(savedOrder.getUserId()).isEqualTo(request.userId());
        assertThat(savedOrder.getProductId()).isEqualTo(request.productId());
        assertThat(savedOrder.getQuantity()).isEqualTo(request.quantity());
        assertThat(savedOrder.getStatus()).isEqualTo(OrderStatus.CREATED);

        assertThat(record.key()).isEqualTo(orderId.toString());
        assertThat(record.value()).isNotNull();
        assertThat(record.headers().lastHeader("message_id")).isNotNull();
        assertThat(record.headers().lastHeader("__TypeId__")).isNotNull();
        assertThat(new String(record.headers().lastHeader("__TypeId__").value(), StandardCharsets.UTF_8))
                .isEqualTo(OrderCreatedEvent.class.getName());

        OrderCreatedEvent event = mapper.readValue(record.value(), OrderCreatedEvent.class);
        assertThat(event.orderId()).isEqualTo(orderId);
        assertThat(event.userId()).isEqualTo(request.userId());
        assertThat(event.username()).isEqualTo(request.username());
        assertThat(event.productId()).isEqualTo(request.productId());
        assertThat(event.quantity()).isEqualTo(request.quantity());
    }

    @Test
    void should_ReturnBadRequestAndNotPublishEvent_When_FieldsAreInvalid() throws Exception {
        // Arrange
        CreateOrderRequest invalidRequest = new CreateOrderRequest(
                null,
                "not-an-email",
                UUID.randomUUID(),
                15
        );
        String successfulEventsTopic = env.getRequiredProperty("successful-events.topic.name");

        // Act & Assert
        mockMvc.perform(post("/api/v1/order")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(mapper.writeValueAsString(invalidRequest)))
                .andExpectAll(
                        status().isBadRequest(),
                        content().contentType(MediaType.APPLICATION_JSON),
                        jsonPath("$.userId").value("The userId field is empty!"),
                        jsonPath("$.username").value("Invalid email address!"),
                        jsonPath("$.quantity").value("The maximum order quantity is 10 pieces!")
                );

        assertThat(orderRepository.findAll()).isEmpty();
        await()
                .during(Duration.ofSeconds(2))
                .atMost(Duration.ofSeconds(3))
                .pollInterval(Duration.ofMillis(100))
                .untilAsserted(() ->
                        assertThat(kafkaCollector.findAll(successfulEventsTopic)).isEmpty()
                );
    }
}
