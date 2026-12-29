package com.transaction_service.kafka.outbox.impl;

import tools.jackson.databind.ObjectMapper;
import com.transaction_service.entity.OutboxEvent;
import com.transaction_service.enums.OutboxStatus;
import com.transaction_service.kafka.outbox.OutboxEventService;
import com.transaction_service.repository.OutboxEventRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;

@Service
@RequiredArgsConstructor
public class OutboxEventServiceImpl implements OutboxEventService {

    private final OutboxEventRepository outboxEventRepository;
    private final ObjectMapper objectMapper;

    @Override
    public void saveEvent(
            String topic,
            String aggregateId,
            String eventType,
            Object payload
    ) {
        if (topic == null || topic.isBlank()) {
            throw new IllegalArgumentException("Outbox event topic must not be blank");
        }

        try {

            String jsonPayload =
                    objectMapper.writeValueAsString(payload);

            OutboxEvent event = OutboxEvent.builder()
                    .topic(topic)
                    .aggregateId(aggregateId)
                    .eventType(eventType)
                    .payload(jsonPayload)
                    .status(OutboxStatus.PENDING)
                    .createdAt(LocalDateTime.now())
                    .publishedAt(null)
                    .retryCount(0)
                    .lastError(null)
                    .build();

            outboxEventRepository.save(event);

        } catch (RuntimeException exception) {

            throw new IllegalStateException(
                    "Could not serialize outbox event",
                    exception
            );
        }
    }
}