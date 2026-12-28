package by.pressf.shoppingcartms.kafka.publisher;

import by.pressf.core.dto.orchestration.events.cart.CreateOrderShoppingCart;
import com.github.f4b6a3.uuid.UuidCreator;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.jspecify.annotations.NullMarked;
import org.springframework.core.env.Environment;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.UUID;
import java.util.concurrent.ExecutionException;

@Slf4j
@Component @NullMarked
@RequiredArgsConstructor
public class KafkaEventPublisher {
    private final Environment env;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    public void sendMessageCreateOrderShoppingCart(String keyMessage, CreateOrderShoppingCart valueMessage) {
        syncSend(env.getRequiredProperty("r-order-w-cart.topic.name"), keyMessage, valueMessage);
    }

    private void syncSend(String topic, String key, Object value) {
        UUID messageId = UuidCreator.getTimeOrderedEpoch();
        ProducerRecord<String, Object> record = new ProducerRecord<>(topic, key, value);
        record.headers().add("message_id", messageId.toString().getBytes(StandardCharsets.UTF_8));

        try {
            kafkaTemplate.send(record).get();
            log.info("The {} message was sent to the {} topic.", value.getClass().getSimpleName(), topic);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new KafkaException("Interrupted while sending message to topic " + topic, e);
        } catch (ExecutionException e) {
            throw new KafkaException("Failed to send message to topic " + topic, e.getCause());
        }
    }
}
