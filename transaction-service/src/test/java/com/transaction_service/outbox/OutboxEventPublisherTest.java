package com.transaction_service.outbox;

import com.transaction_service.entity.OutboxEvent;
import com.transaction_service.enums.OutboxStatus;
import com.transaction_service.repository.OutboxEventRepository;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;

import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class OutboxEventPublisherTest {

    @Mock
    private OutboxEventRepository outboxEventRepository;

    @Mock
    private KafkaTemplate<String, String> kafkaTemplate;

    private OutboxEventPublisher publisher;

    @BeforeEach
    void setUp() {
        publisher = new OutboxEventPublisher(outboxEventRepository, kafkaTemplate);
    }

    @Test
    void publishPendingEvents_sendsToEventTopicAndMarksSent() {
        OutboxEvent event = OutboxEvent.builder()
                .id(UUID.randomUUID())
                .topic("banking.saga.account.command.v1")
                .aggregateId("TRF-100")
                .eventType("RESERVE_FUNDS")
                .payload("{\"amount\":1000}")
                .status(OutboxStatus.PENDING)
                .createdAt(LocalDateTime.now())
                .retryCount(0)
                .lastError("old error")
                .build();

        when(outboxEventRepository.findTop100ByStatusOrderByCreatedAtAsc(OutboxStatus.PENDING))
                .thenReturn(List.of(event));
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.completedFuture(null));

        publisher.publishPendingEvents();

        @SuppressWarnings("unchecked")
        ArgumentCaptor<ProducerRecord<String, String>> captor = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafkaTemplate).send(captor.capture());

        ProducerRecord<String, String> sent = captor.getValue();
        assertEquals("banking.saga.account.command.v1", sent.topic());
        assertEquals("TRF-100", sent.key());
        assertEquals("{\"amount\":1000}", sent.value());
        Header header = sent.headers().lastHeader("eventType");
        assertNotNull(header);
        assertEquals("RESERVE_FUNDS", new String(header.value(), StandardCharsets.UTF_8));

        assertEquals(OutboxStatus.SENT, event.getStatus());
        assertNotNull(event.getPublishedAt());
        assertNull(event.getLastError());
        verify(outboxEventRepository).save(event);
    }

    @Test
    void publishPendingEvents_keepsPendingAndRecordsErrorBelowMaxRetries() {
        OutboxEvent event = OutboxEvent.builder()
                .id(UUID.randomUUID())
                .topic("banking.saga.fraud.command.v1")
                .aggregateId("TRF-200")
                .eventType("VALIDATE_FRAUD_LIMIT")
                .payload("{}")
                .status(OutboxStatus.PENDING)
                .createdAt(LocalDateTime.now())
                .retryCount(2)
                .build();

        when(outboxEventRepository.findTop100ByStatusOrderByCreatedAtAsc(OutboxStatus.PENDING))
                .thenReturn(List.of(event));
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("broker timeout")));

        publisher.publishPendingEvents();

        assertEquals(OutboxStatus.PENDING, event.getStatus());
        assertEquals(3, event.getRetryCount());
        assertNotNull(event.getLastError());
        verify(outboxEventRepository).save(event);
    }

    @Test
    void publishPendingEvents_marksFailedWhenReachingMaxRetries() {
        OutboxEvent event = OutboxEvent.builder()
                .id(UUID.randomUUID())
                .topic("banking.saga.fraud.command.v1")
                .aggregateId("TRF-300")
                .eventType("VALIDATE_FRAUD_LIMIT")
                .payload("{}")
                .status(OutboxStatus.PENDING)
                .createdAt(LocalDateTime.now())
                .retryCount(OutboxEventPublisher.MAX_RETRIES - 1)
                .build();

        when(outboxEventRepository.findTop100ByStatusOrderByCreatedAtAsc(OutboxStatus.PENDING))
                .thenReturn(List.of(event));
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("broker unreachable")));

        publisher.publishPendingEvents();

        assertEquals(OutboxStatus.FAILED, event.getStatus());
        assertEquals(OutboxEventPublisher.MAX_RETRIES, event.getRetryCount());
        assertNotNull(event.getLastError());
        verify(outboxEventRepository).save(event);
    }
}
