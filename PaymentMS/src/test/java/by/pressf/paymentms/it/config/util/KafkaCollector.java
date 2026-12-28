package by.pressf.paymentms.it.config.util;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;

import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;

public class KafkaCollector {
    private final Queue<ConsumerRecord<String, String>> records = new ConcurrentLinkedQueue<>();

    @KafkaListener(
            topics = {
                    "${r-email-w-payment.topic.name}",
                    "${r-user-w-payment.topic.name}",
                    "${successful-events.topic.name}",
                    "${compensating-events.topic.name}",
                    "${errors-successful-events.topic.name}",
                    "${errors-compensating-events.topic.name}",
                    "${payment.dlt.name}"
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

    public List<ConsumerRecord<String, String>> findAll(String topic, String key) {
        return records.stream()
                .filter(r -> topic.equals(r.topic()) && key.equals(r.key()))
                .toList();
    }

    public void clear() {
        records.clear();
    }
}
