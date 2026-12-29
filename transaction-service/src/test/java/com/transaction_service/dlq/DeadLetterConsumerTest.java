package com.transaction_service.dlq;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.support.KafkaHeaders;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class DeadLetterConsumerTest {

    @Mock
    private DeadLetterMessageRepository deadLetterMessageRepository;

    private DeadLetterConsumer consumer;

    @BeforeEach
    void setUp() {
        consumer = new DeadLetterConsumer(deadLetterMessageRepository);
        when(deadLetterMessageRepository.save(any(DeadLetterMessage.class)))
                .thenAnswer(invocation -> {
                    DeadLetterMessage msg = invocation.getArgument(0);
                    msg.setId(UUID.randomUUID());
                    return msg;
                });
    }

    @Test
    void consumeDeadLetter_readsSpringKafkaHeadersAndSavesNewMessage() {
        ConsumerRecord<String, String> record = new ConsumerRecord<>(
                "banking.saga.fraud.command.v1-dlt",
                0,
                12L,
                "TRF-999",
                "{\"bad\":\"json\"}"
        );
        addHeader(record, KafkaHeaders.DLT_ORIGINAL_TOPIC, "banking.saga.fraud.command.v1");
        addHeader(record, KafkaHeaders.DLT_EXCEPTION_FQCN, "java.lang.IllegalArgumentException");
        addHeader(record, KafkaHeaders.DLT_EXCEPTION_MESSAGE, "Invalid payload");
        addHeader(record, "eventType", "VALIDATE_FRAUD_LIMIT");

        consumer.consumeDeadLetter(record);

        ArgumentCaptor<DeadLetterMessage> captor = ArgumentCaptor.forClass(DeadLetterMessage.class);
        verify(deadLetterMessageRepository).save(captor.capture());

        DeadLetterMessage saved = captor.getValue();
        assertEquals("banking.saga.fraud.command.v1", saved.getOriginalTopic());
        assertEquals("banking.saga.fraud.command.v1-dlt", saved.getDltTopic());
        assertEquals("TRF-999", saved.getMessageKey());
        assertEquals("{\"bad\":\"json\"}", saved.getPayload());
        assertEquals("VALIDATE_FRAUD_LIMIT", saved.getEventType());
        assertEquals("java.lang.IllegalArgumentException", saved.getExceptionClass());
        assertEquals("Invalid payload", saved.getErrorMessage());
        assertEquals(DeadLetterStatus.NEW, saved.getStatus());
        assertEquals(0, saved.getReplayCount());
        assertNotNull(saved.getFailedAt());
    }

    @Test
    void consumeDeadLetter_fallsBackToStrippingDltSuffixWhenOriginalTopicHeaderMissing() {
        ConsumerRecord<String, String> record = new ConsumerRecord<>(
                "banking.transaction.completed.v1-dlt",
                0,
                5L,
                "TRF-111",
                "{invalid"
        );

        consumer.consumeDeadLetter(record);

        ArgumentCaptor<DeadLetterMessage> captor = ArgumentCaptor.forClass(DeadLetterMessage.class);
        verify(deadLetterMessageRepository).save(captor.capture());

        DeadLetterMessage saved = captor.getValue();
        assertEquals("banking.transaction.completed.v1", saved.getOriginalTopic());
        assertEquals("banking.transaction.completed.v1-dlt", saved.getDltTopic());
        assertEquals(DeadLetterStatus.NEW, saved.getStatus());
    }

    @Test
    void consumeDeadLetter_truncatesOverlongErrorMessage() {
        ConsumerRecord<String, String> record = new ConsumerRecord<>(
                "banking.user.registered.v1-dlt",
                0,
                1L,
                "user-1",
                "{}"
        );
        addHeader(record, KafkaHeaders.DLT_EXCEPTION_MESSAGE, "x".repeat(2500));

        consumer.consumeDeadLetter(record);

        ArgumentCaptor<DeadLetterMessage> captor = ArgumentCaptor.forClass(DeadLetterMessage.class);
        verify(deadLetterMessageRepository).save(captor.capture());

        DeadLetterMessage saved = captor.getValue();
        assertEquals(2000, saved.getErrorMessage().length());
    }

    private void addHeader(ConsumerRecord<String, String> record, String key, String value) {
        record.headers().add(key, value.getBytes(StandardCharsets.UTF_8));
    }
}
