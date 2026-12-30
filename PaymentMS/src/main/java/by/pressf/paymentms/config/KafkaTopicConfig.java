package by.pressf.paymentms.config;

import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import org.springframework.kafka.config.TopicBuilder;

import java.util.Map;

@Configuration
@RequiredArgsConstructor
public class KafkaTopicConfig {
    private final Environment env;

    @Bean
    NewTopic createPaymentCommandsTopic() {
        return TopicBuilder.name(env.getRequiredProperty("payment.commands.topic.name"))
                .partitions(Integer.parseInt(env.getRequiredProperty("payment.commands.topic.partitions")))
                .replicas(Integer.parseInt(env.getRequiredProperty("payment.commands.topic.replicas")))
                .configs(Map.of("min.insync.replicas",
                        env.getRequiredProperty("payment.commands.topic.min.insync.replicas")))
                .build();
    }

    @Bean
    NewTopic createPaymentDeadLetterTopic() {
        return TopicBuilder.name(env.getRequiredProperty("payment.dlt.name"))
                .partitions(Integer.parseInt(env.getRequiredProperty("payment.dlt.partitions")))
                .replicas(Integer.parseInt(env.getRequiredProperty("payment.dlt.replicas")))
                .configs(Map.of("min.insync.replicas",
                        env.getRequiredProperty("payment.dlt.min.insync.replicas")))
                .build();
    }

    @Bean
    NewTopic createOrderSagaRepliesTopic() {
        return TopicBuilder.name(env.getRequiredProperty("order-saga-replies.topic.name"))
                .partitions(Integer.parseInt(env.getRequiredProperty("order-saga-replies.topic.partitions")))
                .replicas(Integer.parseInt(env.getRequiredProperty("order-saga-replies.topic.replicas")))
                .configs(Map.of("min.insync.replicas",
                        env.getRequiredProperty("order-saga-replies.topic.min.insync.replicas")))
                .build();
    }

    @Bean
    NewTopic createRUserWPaymentEventsTopic() {
        return TopicBuilder.name(env.getRequiredProperty("r-user-w-payment.topic.name"))
                .partitions(Integer.parseInt(env.getRequiredProperty("r-user-w-payment.topic.partitions")))
                .replicas(Integer.parseInt(env.getRequiredProperty("r-user-w-payment.topic.replicas")))
                .configs(Map.of("min.insync.replicas",
                        env.getRequiredProperty("r-user-w-payment.topic.min.insync.replicas")))
                .build();
    }

    @Bean
    NewTopic createRPaymentWUserEventsTopic() {
        return TopicBuilder.name(env.getRequiredProperty("r-payment-w-user.topic.name"))
                .partitions(Integer.parseInt(env.getRequiredProperty("r-payment-w-user.topic.partitions")))
                .replicas(Integer.parseInt(env.getRequiredProperty("r-payment-w-user.topic.replicas")))
                .configs(Map.of("min.insync.replicas",
                        env.getRequiredProperty("r-payment-w-user.topic.min.insync.replicas")))
                .build();
    }

    @Bean
    NewTopic createREmailWPaymentEventsTopic() {
        return TopicBuilder.name(env.getRequiredProperty("r-email-w-payment.topic.name"))
                .partitions(Integer.parseInt(env.getRequiredProperty("r-email-w-payment.topic.partitions")))
                .replicas(Integer.parseInt(env.getRequiredProperty("r-email-w-payment.topic.replicas")))
                .configs(Map.of("min.insync.replicas",
                        env.getRequiredProperty("r-email-w-payment.topic.min.insync.replicas")))
                .build();
    }
}
