package com.fraud_limit_service.config;

import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

// Doc ten cac Kafka topic tu nhom cau hinh app.kafka.topics trong application.yml
@Getter
@Setter
@Component
@ConfigurationProperties(prefix = "app.kafka.topics")
public class KafkaTopicProperties {

    private String sagaFraudCommand;
    private String sagaTransferReply;
}
