package com.transaction_service.kafka.service;

import com.transaction_service.config.KafkaTopicProperties;
import com.transaction_service.kafka.dto.BalanceUpdateEvent;
import com.transaction_service.kafka.dto.TransactionCompletedEvent;
import com.transaction_service.kafka.dto.TransactionFailedEvent;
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
public class TransactionEventPublisher {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final KafkaTopicProperties topics;
    private final ObjectMapper objectMapper;

    public CompletableFuture<SendResult<String, String>>
    publishBalanceUpdateRequested(BalanceUpdateEvent event) {

        return publish(
                topics.getBalanceUpdateRequested(),
                event.getAccountNumber(),
                event
        );
    }

    public CompletableFuture<SendResult<String, String>>
    publishBalanceUpdateNotification(BalanceUpdateEvent event) {

        return publish(
                topics.getBalanceUpdateNotification(),
                event.getReference(),
                event
        );
    }

    public CompletableFuture<SendResult<String, String>>
    publishTransactionCompleted(TransactionCompletedEvent event) {

        return publish(
                topics.getTransactionCompleted(),
                event.getTransactionReference(),
                event
        );
    }

    public CompletableFuture<SendResult<String, String>>
    publishTransactionFailed(TransactionFailedEvent event) {

        return publish(
                topics.getTransactionFailed(),
                event.getTransactionReference(),
                event
        );
    }

    private CompletableFuture<SendResult<String, String>> publish(
            String topic,
            String key,
            Object event) {

        String eventType = event.getClass().getSimpleName();

        try {
            String payload = objectMapper.writeValueAsString(event);
            ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, payload);
            record.headers().add("eventType", eventType.getBytes(StandardCharsets.UTF_8));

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