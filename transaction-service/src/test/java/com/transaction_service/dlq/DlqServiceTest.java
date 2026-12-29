package com.transaction_service.dlq;

import com.transaction_service.exception.BadRequestException;
import com.transaction_service.exception.NotFoundException;
import com.transaction_service.exception.ServiceUnavailableException;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageImpl;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.kafka.core.KafkaTemplate;

import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class DlqServiceTest {

    @Mock
    private DeadLetterMessageRepository deadLetterMessageRepository;

    @Mock
    private KafkaTemplate<String, String> kafkaTemplate;

    private DlqService dlqService;

    @BeforeEach
    void setUp() {
        dlqService = new DlqService(deadLetterMessageRepository, kafkaTemplate);
    }

    @Test
    void getMessages_filtersByStatusWhenProvided() {
        Pageable pageable = PageRequest.of(0, 10);
        Page<DeadLetterMessage> page = new PageImpl<>(List.of(sampleMessage(DeadLetterStatus.NEW)));
        when(deadLetterMessageRepository.findByStatus(DeadLetterStatus.NEW, pageable)).thenReturn(page);

        Page<DeadLetterMessage> result = dlqService.getMessages(DeadLetterStatus.NEW, pageable);

        assertEquals(1, result.getTotalElements());
        verify(deadLetterMessageRepository).findByStatus(DeadLetterStatus.NEW, pageable);
        verify(deadLetterMessageRepository, never()).findAll(pageable);
    }

    @Test
    void getMessages_returnsAllWhenStatusIsNull() {
        Pageable pageable = PageRequest.of(0, 10);
        Page<DeadLetterMessage> page = new PageImpl<>(List.of(sampleMessage(DeadLetterStatus.NEW)));
        when(deadLetterMessageRepository.findAll(pageable)).thenReturn(page);

        Page<DeadLetterMessage> result = dlqService.getMessages(null, pageable);

        assertEquals(1, result.getTotalElements());
        verify(deadLetterMessageRepository).findAll(pageable);
        verify(deadLetterMessageRepository, never()).findByStatus(any(), any());
    }

    @Test
    void replayMessage_sendsOriginalPayloadAndUpdatesStatus() {
        DeadLetterMessage message = sampleMessage(DeadLetterStatus.NEW);
        UUID id = message.getId();
        when(deadLetterMessageRepository.findById(id)).thenReturn(Optional.of(message));
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.completedFuture(null));
        when(deadLetterMessageRepository.save(any(DeadLetterMessage.class)))
                .thenAnswer(invocation -> invocation.getArgument(0));

        DeadLetterMessage replayed = dlqService.replayMessage(id);

        @SuppressWarnings("unchecked")
        ArgumentCaptor<ProducerRecord<String, String>> captor =
                ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafkaTemplate).send(captor.capture());

        ProducerRecord<String, String> sent = captor.getValue();
        assertEquals("banking.saga.fraud.command.v1", sent.topic());
        assertEquals("TRF-100", sent.key());
        assertEquals("{\"amount\":1000}", sent.value());
        Header eventTypeHeader = sent.headers().lastHeader("eventType");
        assertNotNull(eventTypeHeader);
        assertEquals("VALIDATE_FRAUD_LIMIT", new String(eventTypeHeader.value(), StandardCharsets.UTF_8));

        assertEquals(1, replayed.getReplayCount());
        assertEquals(DeadLetterStatus.REPLAYED, replayed.getStatus());
        assertNotNull(replayed.getReplayedAt());
        verify(deadLetterMessageRepository).save(message);
    }

    @Test
    void replayMessage_throwsBadRequestWhenResolved() {
        DeadLetterMessage message = sampleMessage(DeadLetterStatus.RESOLVED);
        UUID id = message.getId();
        when(deadLetterMessageRepository.findById(id)).thenReturn(Optional.of(message));

        assertThrows(BadRequestException.class, () -> dlqService.replayMessage(id));
        verifyNoInteractions(kafkaTemplate);
        verify(deadLetterMessageRepository, never()).save(any());
    }

    @Test
    void replayMessage_throwsNotFoundWhenIdMissing() {
        UUID id = UUID.randomUUID();
        when(deadLetterMessageRepository.findById(id)).thenReturn(Optional.empty());

        assertThrows(NotFoundException.class, () -> dlqService.replayMessage(id));
        verifyNoInteractions(kafkaTemplate);
    }

    @Test
    void replayMessage_throwsServiceUnavailableAndDoesNotSaveWhenKafkaFails() {
        DeadLetterMessage message = sampleMessage(DeadLetterStatus.NEW);
        UUID id = message.getId();
        when(deadLetterMessageRepository.findById(id)).thenReturn(Optional.of(message));
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("broker down")));

        assertThrows(ServiceUnavailableException.class, () -> dlqService.replayMessage(id));
        verify(deadLetterMessageRepository, never()).save(any());
    }

    @Test
    void resolveMessage_marksResolvedAndPreservesTimestampOnRepeat() {
        DeadLetterMessage message = sampleMessage(DeadLetterStatus.NEW);
        UUID id = message.getId();
        when(deadLetterMessageRepository.findById(id)).thenReturn(Optional.of(message));
        when(deadLetterMessageRepository.save(any(DeadLetterMessage.class)))
                .thenAnswer(invocation -> invocation.getArgument(0));

        DeadLetterMessage first = dlqService.resolveMessage(id);
        assertEquals(DeadLetterStatus.RESOLVED, first.getStatus());
        LocalDateTime firstResolvedAt = first.getResolvedAt();
        assertNotNull(firstResolvedAt);

        DeadLetterMessage second = dlqService.resolveMessage(id);
        assertEquals(DeadLetterStatus.RESOLVED, second.getStatus());
        assertEquals(firstResolvedAt, second.getResolvedAt());
        verify(deadLetterMessageRepository, times(1)).save(message);
    }

    private DeadLetterMessage sampleMessage(DeadLetterStatus status) {
        return DeadLetterMessage.builder()
                .id(UUID.randomUUID())
                .originalTopic("banking.saga.fraud.command.v1")
                .dltTopic("banking.saga.fraud.command.v1-dlt")
                .messageKey("TRF-100")
                .payload("{\"amount\":1000}")
                .eventType("VALIDATE_FRAUD_LIMIT")
                .status(status)
                .replayCount(0)
                .failedAt(LocalDateTime.now())
                .build();
    }
}
