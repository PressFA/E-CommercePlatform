package by.pressf.orderms.it.config.util;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;

import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;

public class KafkaCollector {
    private final Queue<ConsumerRecord<String, String>> records = new ConcurrentLinkedQueue<>();

    @KafkaListener(
            topics = {
                    "${successful-events.topic.name}",
                    "${compensating-events.topic.name}",
                    "${product.commands.topic.name}",
                    "${payment.commands.topic.name}",
                    "${user.commands.topic.name}",
                    "${order.commands.topic.name}",
                    "${email-notification.commands.topic.name}",
                    "${errors-successful-events.topic.name}",
                    "${errors-compensating-events.topic.name}",
                    "${order.dlt.name}"
            },
            containerFactory = "testKafkaListenerContainerFactory"
    )
    public void onMessage(ConsumerRecord<String, String> record) { records.add(record); }

    public ConsumerRecord<String, String> find(String topic, String key) {
        return records.stream()
                .filter(r -> topic.equals(r.topic()) && key.equals(r.key()))
                .findFirst()
                .orElse(null);
    }

    public List<ConsumerRecord<String, String>> findAll(String topic) {
        return records.stream()
                .filter(r -> topic.equals(r.topic()))
                .toList();
    }

    public List<ConsumerRecord<String, String>> findAll(String topic, String key) {
        return records.stream()
                .filter(r -> topic.equals(r.topic()) && key.equals(r.key()))
                .toList();
    }

    public void clear() {
        records.clear();
    }
}
