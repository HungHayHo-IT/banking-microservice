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

                ProducerRecord<String, String> record = new ProducerRecord<>(
                        "balance-update-events",
                        event.getAggregateId(),
                        event.getPayload()
                );

                if (event.getEventType() != null) {
                    record.headers().add(
                            "eventType",
                            event.getEventType().getBytes(StandardCharsets.UTF_8)
                    );
                }

                // Gửi event và CHỜ Kafka xác nhận
                kafkaTemplate.send(record).get(5, TimeUnit.SECONDS);

                // Chỉ đánh dấu SENT sau khi Kafka ACK thành công
                event.setStatus(OutboxStatus.SENT);
                event.setPublishedAt(LocalDateTime.now());

                outboxEventRepository.save(event);

                log.info(
                        "Outbox event published successfully. eventId={}",
                        event.getId()
                );

            } catch (Exception e) {

                event.setRetryCount(
                        event.getRetryCount() + 1
                );

                outboxEventRepository.save(event);

                log.error(
                        "Failed to publish outbox event. eventId={}, retryCount={}",
                        event.getId(),
                        event.getRetryCount(),
                        e
                );
            }
        }
    }
}