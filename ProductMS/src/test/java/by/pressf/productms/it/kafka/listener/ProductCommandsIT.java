package by.pressf.productms.it.kafka.listener;

import by.pressf.core.dto.orchestration.commands.product.CancelProductReservationCommand;
import by.pressf.core.dto.orchestration.commands.product.ReserveProductCommand;
import by.pressf.core.dto.orchestration.events.product.ProductReservationCancelFailedEvent;
import by.pressf.core.dto.orchestration.events.product.ProductReservationCanceledEvent;
import by.pressf.core.dto.orchestration.events.product.ProductReservationFailedEvent;
import by.pressf.core.dto.orchestration.events.product.ProductReservedEvent;
import by.pressf.productms.dao.entity.ProductEntity;
import by.pressf.productms.dao.entity.ProductHistoryEntity;
import by.pressf.productms.dao.entity.status.ProductStatus;
import by.pressf.productms.it.config.BaseIT;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.*;
import org.springframework.dao.OptimisticLockingFailureException;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.*;

public class ProductCommandsIT extends BaseIT {
    @BeforeEach
    void setUp() {
        reset(productRepository);
        kafkaCollector.clear();
        eventRepository.deleteAll();
        productHistoryRepository.deleteAll();
        productRepository.deleteAll();
    }

    @Test
    void should_ReserveProductAndPublishSuccessfulEvent_When_ReserveProductCommandIsValid() {
        // Arrange
        ProductEntity product = productRepository.save(ProductEntity.builder()
                .name("Laptop")
                .quantity(10)
                .price(new BigDecimal("1000.00"))
                .version(0)
                .build());

        UUID messageId = UUID.randomUUID();
        ReserveProductCommand command = new ReserveProductCommand(
                UUID.randomUUID(),
                product.getId(),
                UUID.randomUUID(),
                "john_doe",
                2
        );

        // Act
        sendMessage(env.getRequiredProperty("product.commands.topic.name"), command.orderId().toString(),
                command, messageId);

        String topic = env.getRequiredProperty("successful-events.topic.name");
        ConsumerRecord<String, String> record = await()
                .atMost(Duration.ofSeconds(3))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(topic, command.orderId().toString()),
                        Objects::nonNull
                );

        // Assert
        assertThat(record.key()).isEqualTo(command.orderId().toString());
        assertThat(record.value()).isNotNull();
        assertThat(record.headers().lastHeader("message_id")).isNotNull();
        assertThat(record.headers().lastHeader("__TypeId__")).isNotNull();
        assertThat(new String(record.headers().lastHeader("__TypeId__").value(), StandardCharsets.UTF_8))
                .isEqualTo(ProductReservedEvent.class.getName());

        ProductReservedEvent event = mapper.readValue(record.value(), ProductReservedEvent.class);
        assertThat(event.orderId()).isEqualTo(command.orderId());
        assertThat(event.userId()).isEqualTo(command.userId());
        assertThat(event.username()).isEqualTo(command.username());
        assertThat(event.amount()).isEqualByComparingTo(new BigDecimal("2000.00"));

        product = productRepository.findById(product.getId())
                .orElseThrow(() -> new AssertionError("Товар не найден в БД"));
        assertThat(product.getQuantity()).isEqualTo(8);

        Optional<ProductHistoryEntity> history = productHistoryRepository.findByOrderId(command.orderId());
        assertThat(history).isPresent();
        assertThat(history.get().getStatus()).isEqualTo(ProductStatus.RESERVED);
        assertThat(history.get().getQuantity()).isEqualTo(2);

        assertThat(eventRepository.existsById(messageId)).isTrue();
    }

    @Test
    void should_IgnoreDuplicateMessage_When_SameReserveCommandSentTwice() {
        // Arrange
        ProductEntity product = productRepository.save(ProductEntity.builder()
                .name("Mouse")
                .quantity(10)
                .price(new BigDecimal("25.00"))
                .version(0)
                .build());

        UUID messageId = UUID.randomUUID();
        ReserveProductCommand command = new ReserveProductCommand(
                UUID.randomUUID(),
                product.getId(),
                UUID.randomUUID(),
                "john_doe",
                1
        );

        String commandsTopic = env.getRequiredProperty("product.commands.topic.name");
        String successTopic = env.getRequiredProperty("successful-events.topic.name");
        String errorsTopic = env.getRequiredProperty("errors-successful-events.topic.name");

        // Act
        sendMessage(commandsTopic, command.orderId().toString(), command, messageId);
        await()
                .atMost(Duration.ofSeconds(3))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(successTopic, command.orderId().toString()),
                        Objects::nonNull
                );

        sendMessage(commandsTopic, command.orderId().toString(), command, messageId);

        // Assert
        await()
                .during(Duration.ofSeconds(3))
                .atMost(Duration.ofSeconds(4))
                .pollInterval(Duration.ofMillis(100))
                .untilAsserted(() -> {
                    assertThat(kafkaCollector.findAll(successTopic, command.orderId().toString())).hasSize(1);
                    assertThat(kafkaCollector.find(errorsTopic, command.orderId().toString())).isNull();
                    assertThat(kafkaCollector.find(env.getRequiredProperty("product.dlt.name"),
                            command.orderId().toString())).isNull();
                });

        product = productRepository.findById(product.getId())
                .orElseThrow(() -> new AssertionError("Товар не найден в БД"));
        assertThat(product.getQuantity()).isEqualTo(9);
        assertThat(productHistoryRepository.count()).isEqualTo(1);
    }

    @Test
    void should_PublishToErrorsSuccessfulTopicWithoutRetries_When_ProductInsufficientDuringReservation() {
        // Arrange
        ProductEntity product = productRepository.save(ProductEntity.builder()
                .name("Tablet")
                .quantity(1)
                .price(new BigDecimal("300.00"))
                .version(0)
                .build());
        clearInvocations(productRepository);

        UUID messageId = UUID.randomUUID();
        ReserveProductCommand command = new ReserveProductCommand(
                UUID.randomUUID(),
                product.getId(),
                UUID.randomUUID(),
                "john_doe",
                10
        );

        // Act
        sendMessage(env.getRequiredProperty("product.commands.topic.name"), command.orderId().toString(),
                command, messageId);

        String topic = env.getRequiredProperty("errors-successful-events.topic.name");
        ConsumerRecord<String, String> record = await()
                .atMost(Duration.ofSeconds(3))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(topic, command.orderId().toString()),
                        Objects::nonNull
                );

        String dltTopic = env.getRequiredProperty("product.dlt.name");
        ConsumerRecord<String, String> dltRecord = await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(dltTopic, command.orderId().toString()),
                        Objects::nonNull
                );

        // Assert
        verify(productRepository, times(1)).findById(product.getId());
        verify(productRepository, never()).save(any());

        assertThat(record.key()).isEqualTo(command.orderId().toString());
        assertThat(record.value()).isNotNull();
        assertThat(record.headers().lastHeader("message_id")).isNotNull();

        ProductReservationFailedEvent failedEvent =
                mapper.readValue(record.value(), ProductReservationFailedEvent.class);
        assertThat(failedEvent.orderId()).isEqualTo(command.orderId());
        assertThat(failedEvent.username()).isEqualTo(command.username());

        assertThat(dltRecord.key()).isEqualTo(command.orderId().toString());
        assertThat(dltRecord.value()).isNotNull();
        assertThat(dltRecord.headers().lastHeader("message_id")).isNotNull();
        assertThat(new String(dltRecord.headers().lastHeader("message_id").value(), StandardCharsets.UTF_8))
                .isEqualTo(messageId.toString());

        ReserveProductCommand dltCommand = mapper.readValue(dltRecord.value(), ReserveProductCommand.class);
        assertThat(dltCommand.orderId()).isEqualTo(command.orderId());
        assertThat(dltCommand.productId()).isEqualTo(command.productId());
        assertThat(dltCommand.quantity()).isEqualTo(command.quantity());

        ProductEntity productCheck = productRepository.findById(product.getId())
                .orElseThrow(() -> new AssertionError("Товар не найден в БД"));
        assertThat(productCheck.getQuantity()).isEqualTo(1);
        assertThat(productHistoryRepository.findByOrderId(command.orderId())).isEmpty();
        assertThat(eventRepository.existsById(messageId)).isFalse();
    }

    @Test
    void should_PublishToErrorsSuccessfulTopicWithoutRetries_When_ProductNotFoundDuringReservation() {
        // Arrange
        clearInvocations(productRepository);
        UUID messageId = UUID.randomUUID();
        ReserveProductCommand command = new ReserveProductCommand(
                UUID.randomUUID(),
                UUID.randomUUID(),
                UUID.randomUUID(),
                "john_doe",
                2
        );

        // Act
        sendMessage(env.getRequiredProperty("product.commands.topic.name"), command.orderId().toString(),
                command, messageId);

        String topic = env.getRequiredProperty("errors-successful-events.topic.name");
        ConsumerRecord<String, String> record = await()
                .atMost(Duration.ofSeconds(3))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(topic, command.orderId().toString()),
                        Objects::nonNull
                );

        String dltTopic = env.getRequiredProperty("product.dlt.name");
        ConsumerRecord<String, String> dltRecord = await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(dltTopic, command.orderId().toString()),
                        Objects::nonNull
                );

        // Assert
        verify(productRepository, times(1)).findById(command.productId());
        verify(productRepository, never()).save(any());

        assertThat(record.key()).isEqualTo(command.orderId().toString());
        assertThat(record.value()).isNotNull();
        assertThat(record.headers().lastHeader("message_id")).isNotNull();

        ProductReservationFailedEvent failedEvent =
                mapper.readValue(record.value(), ProductReservationFailedEvent.class);
        assertThat(failedEvent.orderId()).isEqualTo(command.orderId());
        assertThat(failedEvent.username()).isEqualTo(command.username());

        assertThat(dltRecord.key()).isEqualTo(command.orderId().toString());
        assertThat(dltRecord.value()).isNotNull();
        assertThat(dltRecord.headers().lastHeader("message_id")).isNotNull();
        assertThat(new String(dltRecord.headers().lastHeader("message_id").value(), StandardCharsets.UTF_8))
                .isEqualTo(messageId.toString());

        ReserveProductCommand dltCommand = mapper.readValue(dltRecord.value(), ReserveProductCommand.class);
        assertThat(dltCommand.orderId()).isEqualTo(command.orderId());
        assertThat(dltCommand.productId()).isEqualTo(command.productId());
        assertThat(dltCommand.quantity()).isEqualTo(command.quantity());

        assertThat(productHistoryRepository.findByOrderId(command.orderId())).isEmpty();
        assertThat(eventRepository.existsById(messageId)).isFalse();
    }

    @Test
    void should_PublishToErrorsSuccessfulTopicAfterRetries_When_OptimisticLockingFailureOccursDuringReservation() {
        // Arrange
        ProductEntity product = productRepository.save(ProductEntity.builder()
                .name("Smartphone")
                .quantity(5)
                .price(new BigDecimal("500.00"))
                .version(0)
                .build());
        clearInvocations(productRepository);

        doThrow(new OptimisticLockingFailureException("!!!errors!!!")).when(productRepository)
                .save(argThat(p -> "Smartphone".equals(p.getName())));

        UUID messageId = UUID.randomUUID();
        ReserveProductCommand command = new ReserveProductCommand(
                UUID.randomUUID(),
                product.getId(),
                UUID.randomUUID(),
                "john_doe",
                1
        );

        // Act
        sendMessage(env.getRequiredProperty("product.commands.topic.name"), command.orderId().toString(),
                command, messageId);

        String topic = env.getRequiredProperty("errors-successful-events.topic.name");
        ConsumerRecord<String, String> record = await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(topic, command.orderId().toString()),
                        Objects::nonNull
                );

        String dltTopic = env.getRequiredProperty("product.dlt.name");
        ConsumerRecord<String, String> dltRecord = await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(dltTopic, command.orderId().toString()),
                        Objects::nonNull
                );

        // Assert
        verify(productRepository, times(3))
                .save(argThat(p -> "Smartphone".equals(p.getName())));

        assertThat(record.key()).isEqualTo(command.orderId().toString());
        assertThat(record.value()).isNotNull();
        assertThat(record.headers().lastHeader("message_id")).isNotNull();

        ProductReservationFailedEvent failedEvent =
                mapper.readValue(record.value(), ProductReservationFailedEvent.class);
        assertThat(failedEvent.orderId()).isEqualTo(command.orderId());
        assertThat(failedEvent.username()).isEqualTo(command.username());

        assertThat(dltRecord.key()).isEqualTo(command.orderId().toString());
        assertThat(dltRecord.value()).isNotNull();
        assertThat(dltRecord.headers().lastHeader("message_id")).isNotNull();
        assertThat(new String(dltRecord.headers().lastHeader("message_id").value(), StandardCharsets.UTF_8))
                .isEqualTo(messageId.toString());

        ReserveProductCommand dltCommand = mapper.readValue(dltRecord.value(), ReserveProductCommand.class);
        assertThat(dltCommand.orderId()).isEqualTo(command.orderId());
        assertThat(dltCommand.productId()).isEqualTo(command.productId());
        assertThat(dltCommand.quantity()).isEqualTo(command.quantity());

        ProductEntity productCheck = productRepository.findById(product.getId())
                .orElseThrow(() -> new AssertionError("Товар не найден в БД"));
        assertThat(productCheck.getQuantity()).isEqualTo(5);
        assertThat(productHistoryRepository.findByOrderId(command.orderId())).isEmpty();
        assertThat(eventRepository.existsById(messageId)).isFalse();
    }

    @Test
    void should_CancelReservationAndPublishCompensatingEvent_When_CancelProductReservationCommandIsValid() {
        // Arrange
        ProductEntity product = productRepository.save(ProductEntity.builder()
                .name("Headphones")
                .quantity(5)
                .price(new BigDecimal("100.00"))
                .version(0)
                .build());

        UUID orderId = UUID.randomUUID();
        ProductHistoryEntity history = productHistoryRepository.save(ProductHistoryEntity.builder()
                .orderId(orderId)
                .product(product)
                .quantity(3)
                .status(ProductStatus.RESERVED)
                .build());

        UUID messageId = UUID.randomUUID();
        CancelProductReservationCommand command = new CancelProductReservationCommand(
                orderId,
                "john_doe"
        );

        // Act
        sendMessage(env.getRequiredProperty("product.commands.topic.name"), command.orderId().toString(),
                command, messageId);

        String topic = env.getRequiredProperty("compensating-events.topic.name");
        ConsumerRecord<String, String> record = await()
                .atMost(Duration.ofSeconds(3))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(topic, command.orderId().toString()),
                        Objects::nonNull
                );

        // Assert
        assertThat(record.key()).isEqualTo(command.orderId().toString());
        assertThat(record.value()).isNotNull();
        assertThat(record.headers().lastHeader("message_id")).isNotNull();
        assertThat(record.headers().lastHeader("__TypeId__")).isNotNull();
        assertThat(new String(record.headers().lastHeader("__TypeId__").value(), StandardCharsets.UTF_8))
                .isEqualTo(ProductReservationCanceledEvent.class.getName());

        ProductReservationCanceledEvent event =
                mapper.readValue(record.value(), ProductReservationCanceledEvent.class);
        assertThat(event.orderId()).isEqualTo(command.orderId());
        assertThat(event.username()).isEqualTo(command.username());

        product = productRepository.findById(product.getId())
                .orElseThrow(() -> new AssertionError("Товар не найден в БД"));
        assertThat(product.getQuantity()).isEqualTo(8);

        history = productHistoryRepository.findById(history.getId())
                .orElseThrow(() -> new AssertionError("История товара не найдена в БД"));
        assertThat(history.getStatus()).isEqualTo(ProductStatus.CANCELLED);
        assertThat(history.getUpdatedAt()).isNotNull();

        assertThat(eventRepository.existsById(messageId)).isTrue();
    }

    @Test
    void should_PublishToErrorsCompensatingTopicWithoutRetries_When_ProductHistoryNotFoundDuringCancellation() {
        // Arrange
        clearInvocations(productRepository);
        UUID messageId = UUID.randomUUID();
        CancelProductReservationCommand command = new CancelProductReservationCommand(
                UUID.randomUUID(),
                "john_doe"
        );

        // Act
        sendMessage(env.getRequiredProperty("product.commands.topic.name"), command.orderId().toString(),
                command, messageId);

        String topic = env.getRequiredProperty("errors-compensating-events.topic.name");
        ConsumerRecord<String, String> record = await()
                .atMost(Duration.ofSeconds(3))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(topic, command.orderId().toString()),
                        Objects::nonNull
                );

        String dltTopic = env.getRequiredProperty("product.dlt.name");
        ConsumerRecord<String, String> dltRecord = await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(dltTopic, command.orderId().toString()),
                        Objects::nonNull
                );

        // Assert
        verifyNoInteractions(productRepository);

        assertThat(record.key()).isEqualTo(command.orderId().toString());
        assertThat(record.value()).isNotNull();
        assertThat(record.headers().lastHeader("message_id")).isNotNull();

        ProductReservationCancelFailedEvent failedEvent =
                mapper.readValue(record.value(), ProductReservationCancelFailedEvent.class);
        assertThat(failedEvent.orderId()).isEqualTo(command.orderId());
        assertThat(failedEvent.username()).isEqualTo(command.username());

        assertThat(dltRecord.key()).isEqualTo(command.orderId().toString());
        assertThat(dltRecord.value()).isNotNull();
        assertThat(dltRecord.headers().lastHeader("message_id")).isNotNull();
        assertThat(new String(dltRecord.headers().lastHeader("message_id").value(), StandardCharsets.UTF_8))
                .isEqualTo(messageId.toString());

        CancelProductReservationCommand dltCommand =
                mapper.readValue(dltRecord.value(), CancelProductReservationCommand.class);
        assertThat(dltCommand.orderId()).isEqualTo(command.orderId());
        assertThat(dltCommand.username()).isEqualTo(command.username());

        assertThat(eventRepository.existsById(messageId)).isFalse();
    }

    @Test
    void should_IgnoreDuplicateMessage_When_SameCancelCommandSentTwice() {
        // Arrange
        ProductEntity product = productRepository.save(ProductEntity.builder()
                .name("Keyboard")
                .quantity(5)
                .price(new BigDecimal("100.00"))
                .version(0)
                .build());

        UUID orderId = UUID.randomUUID();
        ProductHistoryEntity history = productHistoryRepository.save(ProductHistoryEntity.builder()
                .orderId(orderId)
                .product(product)
                .quantity(3)
                .status(ProductStatus.RESERVED)
                .build());

        UUID messageId = UUID.randomUUID();
        CancelProductReservationCommand command = new CancelProductReservationCommand(
                orderId,
                "john_doe"
        );

        String commandsTopic = env.getRequiredProperty("product.commands.topic.name");
        String compensatingTopic = env.getRequiredProperty("compensating-events.topic.name");
        String errorsTopic = env.getRequiredProperty("errors-compensating-events.topic.name");
        String dltTopic = env.getRequiredProperty("product.dlt.name");

        // Act
        sendMessage(commandsTopic, command.orderId().toString(), command, messageId);
        await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(compensatingTopic, command.orderId().toString()),
                        Objects::nonNull
                );

        sendMessage(commandsTopic, command.orderId().toString(), command, messageId);

        // Assert
        await()
                .during(Duration.ofSeconds(3))
                .atMost(Duration.ofSeconds(4))
                .pollInterval(Duration.ofMillis(100))
                .untilAsserted(() -> {
                    assertThat(kafkaCollector.findAll(compensatingTopic, command.orderId().toString())).hasSize(1);
                    assertThat(kafkaCollector.find(errorsTopic, command.orderId().toString())).isNull();
                    assertThat(kafkaCollector.find(dltTopic, command.orderId().toString())).isNull();
                });

        ProductEntity updatedProduct = productRepository.findById(product.getId())
                .orElseThrow(() -> new AssertionError("Товар не найден в БД"));
        assertThat(updatedProduct.getQuantity()).isEqualTo(8);

        ProductHistoryEntity updatedHistory = productHistoryRepository.findById(history.getId())
                .orElseThrow(() -> new AssertionError("История товара не найдена в БД"));
        assertThat(updatedHistory.getStatus()).isEqualTo(ProductStatus.CANCELLED);
    }

    @Test
    void should_PublishToErrorsCompensatingAndDltAfterRetries_When_OptimisticLockingFailureOccursDuringCancellation() {
        // Arrange
        ProductEntity product = productRepository.save(ProductEntity.builder()
                .name("Monitor")
                .quantity(5)
                .price(new BigDecimal("300.00"))
                .version(0)
                .build());

        UUID orderId = UUID.randomUUID();
        ProductHistoryEntity history = productHistoryRepository.save(ProductHistoryEntity.builder()
                .orderId(orderId)
                .product(product)
                .quantity(2)
                .status(ProductStatus.RESERVED)
                .build());
        clearInvocations(productRepository);

        doThrow(new OptimisticLockingFailureException("!!!errors!!!")).when(productRepository)
                .save(argThat(p -> "Monitor".equals(p.getName())));

        UUID messageId = UUID.randomUUID();
        CancelProductReservationCommand command = new CancelProductReservationCommand(
                orderId,
                "john_doe"
        );

        String errorsTopic = env.getRequiredProperty("errors-compensating-events.topic.name");
        String dltTopic = env.getRequiredProperty("product.dlt.name");

        // Act
        sendMessage(env.getRequiredProperty("product.commands.topic.name"), command.orderId().toString(),
                command, messageId);

        ConsumerRecord<String, String> errorRecord = await()
                .atMost(Duration.ofSeconds(12))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(errorsTopic, command.orderId().toString()),
                        Objects::nonNull
                );

        ConsumerRecord<String, String> dltRecord = await()
                .atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(100))
                .until(
                        () -> kafkaCollector.find(dltTopic, command.orderId().toString()),
                        Objects::nonNull
                );

        // Assert
        verify(productRepository, times(3))
                .save(argThat(p -> "Monitor".equals(p.getName())));

        assertThat(errorRecord.key()).isEqualTo(command.orderId().toString());
        assertThat(errorRecord.value()).isNotNull();
        assertThat(errorRecord.headers().lastHeader("message_id")).isNotNull();

        ProductReservationCancelFailedEvent failedEvent =
                mapper.readValue(errorRecord.value(), ProductReservationCancelFailedEvent.class);
        assertThat(failedEvent.orderId()).isEqualTo(command.orderId());
        assertThat(failedEvent.username()).isEqualTo(command.username());

        assertThat(dltRecord.key()).isEqualTo(command.orderId().toString());
        assertThat(dltRecord.value()).isNotNull();
        assertThat(dltRecord.headers().lastHeader("message_id")).isNotNull();
        assertThat(new String(dltRecord.headers().lastHeader("message_id").value(), StandardCharsets.UTF_8))
                .isEqualTo(messageId.toString());

        CancelProductReservationCommand dltCommand =
                mapper.readValue(dltRecord.value(), CancelProductReservationCommand.class);
        assertThat(dltCommand.orderId()).isEqualTo(command.orderId());
        assertThat(dltCommand.username()).isEqualTo(command.username());

        ProductEntity unchangedProduct = productRepository.findById(product.getId())
                .orElseThrow(() -> new AssertionError("Товар не найден в БД"));
        assertThat(unchangedProduct.getQuantity()).isEqualTo(5);

        ProductHistoryEntity unchangedHistory = productHistoryRepository.findById(history.getId())
                .orElseThrow(() -> new AssertionError("История товара не найдена в БД"));
        assertThat(unchangedHistory.getStatus()).isEqualTo(ProductStatus.RESERVED);
        assertThat(unchangedHistory.getUpdatedAt()).isNull();

        assertThat(eventRepository.existsById(messageId)).isFalse();
    }
}
