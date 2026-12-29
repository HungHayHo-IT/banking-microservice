package com.fraud_limit_service.kafka.service;

import com.fraud_limit_service.config.KafkaTopicProperties;
import com.fraud_limit_service.kafka.dto.TransferSagaReply;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;
import tools.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;

// Gửi phản hồi Saga dạng JSON String kèm header eventType và correlationId để thống nhất giữa các service
@Service
@RequiredArgsConstructor
@Slf4j
public class FraudEventPublisher {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final KafkaTopicProperties topics;
    private final ObjectMapper objectMapper;

    public CompletableFuture<SendResult<String, String>> publishSagaReply(TransferSagaReply reply) {
        String topic = topics.getSagaTransferReply();
        String key = reply.getTransactionReference();
        String eventType = reply.getReplyType();

        try {
            String payload = objectMapper.writeValueAsString(reply);
            ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, payload);
            if (eventType != null) {
                record.headers().add("eventType", eventType.getBytes(StandardCharsets.UTF_8));
            }
            if (reply.getCorrelationId() != null) {
                record.headers().add("correlationId", reply.getCorrelationId().getBytes(StandardCharsets.UTF_8));
            }

            return kafkaTemplate.send(record).whenComplete((result, exception) -> {
                if (exception != null) {
                    log.error("Kafka publish failed. topic={}, key={}, eventType={}",
                            topic, key, eventType, exception);
                    return;
                }
                var metadata = result.getRecordMetadata();
                log.info("Kafka publish succeeded. topic={}, partition={}, offset={}, key={}, eventType={}",
                        metadata.topic(), metadata.partition(), metadata.offset(), key, eventType);
            });
        } catch (RuntimeException exception) {
            log.error("Kafka send could not be started. topic={}, key={}, eventType={}",
                    topic, key, eventType, exception);
            return CompletableFuture.failedFuture(exception);
        }
    }
}
