package com.transaction_service.outbox;

import com.transaction_service.entity.OutboxEvent;
import com.transaction_service.enums.OutboxStatus;
import com.transaction_service.repository.OutboxEventRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.util.List;
import java.util.concurrent.TimeUnit;

@Component
@RequiredArgsConstructor
@Slf4j
public class OutboxEventPublisher {

    public static final int MAX_RETRIES = 5;
    private static final int MAX_ERROR_LENGTH = 1000;

    private final OutboxEventRepository outboxEventRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;

    @Scheduled(fixedDelay = 5000)
    public void publishPendingEvents() {

        List<OutboxEvent> events =
                outboxEventRepository
                        .findTop100ByStatusOrderByCreatedAtAsc(
                                OutboxStatus.PENDING
                        );

        for (OutboxEvent event : events) {

            try {
                if (event.getTopic() == null || event.getTopic().isBlank()) {
                    throw new IllegalStateException("Outbox event topic is missing");
                }

                ProducerRecord<String, String> record = new ProducerRecord<>(
                        event.getTopic(),
                        event.getAggregateId(),
                        event.getPayload()
                );

                if (event.getEventType() != null) {
                    record.headers().add(
                            "eventType",
                            event.getEventType().getBytes(StandardCharsets.UTF_8)
                    );
                }

                kafkaTemplate.send(record).get(5, TimeUnit.SECONDS);

                event.setStatus(OutboxStatus.SENT);
                event.setPublishedAt(LocalDateTime.now());
                event.setLastError(null);

                outboxEventRepository.save(event);

                log.info(
                        "Outbox event published successfully. eventId={}, topic={}, eventType={}",
                        event.getId(),
                        event.getTopic(),
                        event.getEventType()
                );

            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                recordFailure(event, e);
            } catch (Exception e) {
                recordFailure(event, e);
            }
        }
    }

    private void recordFailure(OutboxEvent event, Exception e) {
        int nextRetry = (event.getRetryCount() == null ? 0 : event.getRetryCount()) + 1;
        event.setRetryCount(nextRetry);

        String message = e.getMessage() != null && !e.getMessage().isBlank()
                ? e.getMessage()
                : e.getClass().getSimpleName();
        if (message.length() > MAX_ERROR_LENGTH) {
            message = message.substring(0, MAX_ERROR_LENGTH);
        }
        event.setLastError(message);

        if (nextRetry >= MAX_RETRIES) {
            event.setStatus(OutboxStatus.FAILED);
        }

        outboxEventRepository.save(event);

        log.error(
                "Failed to publish outbox event. eventId={}, topic={}, retryCount={}, status={}",
                event.getId(),
                event.getTopic(),
                event.getRetryCount(),
                event.getStatus(),
                e
        );
    }
}