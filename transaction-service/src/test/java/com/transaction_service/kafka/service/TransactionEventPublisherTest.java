package com.transaction_service.kafka.service;

import com.transaction_service.config.KafkaTopicProperties;
import com.transaction_service.kafka.dto.TransactionCompletedEvent;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class TransactionEventPublisherTest {

    @Mock
    private KafkaTemplate<String, String> kafkaTemplate;

    @Test
    void publishTransactionCompletedSendsJsonStringWithEventTypeHeader() {
        KafkaTopicProperties topics = new KafkaTopicProperties();
        topics.setTransactionCompleted("banking.transaction.completed.v1");

        ObjectMapper objectMapper = JsonMapper.builder().build();
        TransactionEventPublisher publisher =
                new TransactionEventPublisher(kafkaTemplate, topics, objectMapper);

        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(new CompletableFuture<>());

        TransactionCompletedEvent event = TransactionCompletedEvent.builder()
                .transactionReference("TRF-12345")
                .amount(new BigDecimal("100000"))
                .currency("VND")
                .build();

        publisher.publishTransactionCompleted(event);

        @SuppressWarnings("unchecked")
        ArgumentCaptor<ProducerRecord<String, String>> captor =
                ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafkaTemplate).send(captor.capture());

        ProducerRecord<String, String> sent = captor.getValue();
        assertEquals("banking.transaction.completed.v1", sent.topic());
        assertEquals("TRF-12345", sent.key());
        assertNotNull(sent.value());
        assertTrue(sent.value().contains("\"transactionReference\":\"TRF-12345\""));

        Header eventTypeHeader = sent.headers().lastHeader("eventType");
        assertNotNull(eventTypeHeader);
        assertEquals(
                "TransactionCompletedEvent",
                new String(eventTypeHeader.value(), StandardCharsets.UTF_8)
        );
    }
}
