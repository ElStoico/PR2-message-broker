package com.messagebroker.messagebroker.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {

    @Bean
    public NewTopic orderStatusChangedEventsTopic() {
        return TopicBuilder.name("order_status_changed_events")
                .partitions(1)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic inventoryUpdateEventsTopic() {
        return TopicBuilder.name("inventory_update_events")
                .partitions(1)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic paymentReceivedEventsTopic() {
        return TopicBuilder.name("payment_received_events")
                .partitions(1)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic paymentCompletedEventsTopic() {
        return TopicBuilder.name("payment_completed_events")
                .partitions(1)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic orderShippedEventsTopic() {
        return TopicBuilder.name("order_shipped_events")
                .partitions(1)
                .replicas(1)
                .build();
    }
}
