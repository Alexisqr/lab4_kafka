package com.example.demo.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {

    @Bean
    public NewTopic topic1() {
        return TopicBuilder.name("Topic1").partitions(1).replicas(1).build();
    }

    @Bean
    public NewTopic avgDuration() {
        return TopicBuilder.name("avg-duration-per-day").partitions(1).replicas(1).build();
    }

    @Bean
    public NewTopic tripCount() {
        return TopicBuilder.name("trip-count-per-day").partitions(1).replicas(1).build();
    }

    @Bean
    public NewTopic topStartStation() {
        return TopicBuilder.name("top-start-station-per-day").partitions(1).replicas(1).build();
    }

    @Bean
    public NewTopic top3Stations() {
        return TopicBuilder.name("top3-stations-per-day").partitions(1).replicas(1).build();
    }
}
