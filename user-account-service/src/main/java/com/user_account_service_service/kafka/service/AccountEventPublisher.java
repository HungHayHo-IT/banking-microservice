package com.user_account_service_service.kafka.service;

import com.user_account_service_service.config.KafkaTopicProperties;
import com.user_account_service_service.kafka.dto.BalanceUpdateEvent;
import com.user_account_service_service.kafka.dto.TransferSagaReply;
import com.user_account_service_service.kafka.dto.UserRegisteredEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;
import tools.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;

@Service
@RequiredArgsConstructor
@Slf4j
public class AccountEventPublisher {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final KafkaTopicProperties topics;
    private final ObjectMapper objectMapper;

    public CompletableFuture<SendResult<String, String>> publishUserRegisteredEvent(UserRegisteredEvent event) {
        return publish(
                topics.getUserRegistered(),
                event.getUserId().toString(),
                "banking.user.registered",
                event.getCorrelationId(),
                event
        );
    }

    public CompletableFuture<SendResult<String, String>> publishBalanceUpdateNotification(BalanceUpdateEvent event) {
        return publish(
                topics.getBalanceUpdateNotification(),
                event.getAccountNumber(),
                "banking.balance.updated",
                null,
                event
        );
    }

    public CompletableFuture<SendResult<String, String>> publishSagaReply(TransferSagaReply reply) {
        return publish(
                topics.getSagaTransferReply(),
                reply.getTransactionReference(),
                reply.getReplyType(),
                reply.getCorrelationId(),
                reply
        );
    }

    // Chuẩn hóa gửi message JSON dạng String kèm header eventType và correlationId
    // giúp bỏ phụ thuộc spring.json.type.mapping giữa các microservice và replay DLQ không lỗi class.
    private CompletableFuture<SendResult<String, String>> publish(
            String topic,
            String key,
            String eventType,
            String correlationId,
            Object event) {

        try {
            String payload = objectMapper.writeValueAsString(event);
            ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, payload);
            if (eventType != null) {
                record.headers().add("eventType", eventType.getBytes(StandardCharsets.UTF_8));
            }
            if (correlationId != null) {
                record.headers().add("correlationId", correlationId.getBytes(StandardCharsets.UTF_8));
            }

            return kafkaTemplate
                    .send(record)
                    .whenComplete((result, exception) -> {
                        if (exception != null) {
                            log.error(
                                    "Kafka publish failed. topic={}, key={}, eventType={}",
                                    topic,
                                    key,
                                    eventType,
                                    exception
                            );
                            return;
                        }

                        var metadata = result.getRecordMetadata();
                        log.info(
                                "Kafka publish succeeded. topic={}, partition={}, offset={}, key={}, eventType={}",
                                metadata.topic(),
                                metadata.partition(),
                                metadata.offset(),
                                key,
                                eventType
                        );
                    });
        } catch (RuntimeException exception) {
            log.error(
                    "Kafka send could not be started. topic={}, key={}, eventType={}",
                    topic,
                    key,
                    eventType,
                    exception
            );
            return CompletableFuture.failedFuture(exception);
        }
    }
}
