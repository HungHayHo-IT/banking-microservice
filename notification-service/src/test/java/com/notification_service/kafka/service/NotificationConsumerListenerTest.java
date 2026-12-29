package com.notification_service.kafka.service;

import com.notification_service.entity.ProcessedEvent;
import com.notification_service.enums.transaction.TransactionDirection;
import com.notification_service.kafka.dto.BalanceUpdateEvent;
import com.notification_service.kafka.dto.TransactionCompletedEvent;
import com.notification_service.repository.ProcessedEventRepository;
import com.notification_service.service.EmailService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.test.util.ReflectionTestUtils;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class NotificationConsumerListenerTest {

    private static final String CONSUMER_GROUP = "notification-service-v1";

    @Mock
    private EmailService emailService;
    @Mock
    private ProcessedEventRepository processedEventRepository;

    private ObjectMapper objectMapper;
    private NotificationConsumerListener listener;

    @BeforeEach
    void setUp() {
        objectMapper = JsonMapper.builder().build();
        listener = new NotificationConsumerListener(emailService, processedEventRepository, objectMapper);
        ReflectionTestUtils.setField(listener, "consumerGroup", CONSUMER_GROUP);
    }

    @Test
    void consumeTransactionCompleted_transferSendsBothEmails() {
        UUID eventId = UUID.randomUUID();
        TransactionCompletedEvent event = baseEvent(eventId, "TRANSFER",
                "0000000001", "alice@example.com", "Alice", new BigDecimal("700000"),
                "0000000002", "bob@example.com", "Bob", new BigDecimal("500000"));
        when(processedEventRepository.existsByEventIdAndConsumerGroup(eventId, CONSUMER_GROUP)).thenReturn(false);

        listener.consumeTransactionCompletedEvent(toRecord(event));

        ArgumentCaptor<BalanceUpdateEvent> captor = ArgumentCaptor.forClass(BalanceUpdateEvent.class);
        verify(emailService, times(2)).sendTransactionAlertEmail(captor.capture());
        List<BalanceUpdateEvent> sent = captor.getAllValues();
        assertEquals(TransactionDirection.DEBIT, sent.get(0).getTransactionDirection());
        assertEquals("alice@example.com", sent.get(0).getEmail());
        assertEquals(TransactionDirection.CREDIT, sent.get(1).getTransactionDirection());
        assertEquals("bob@example.com", sent.get(1).getEmail());
        verify(processedEventRepository).save(any(ProcessedEvent.class));
    }

    @Test
    void consumeTransactionCompleted_depositSkipsVaultAndSendsCreditOnly() {
        UUID eventId = UUID.randomUUID();
        TransactionCompletedEvent event = baseEvent(eventId, "DEPOSIT",
                "BANK_NOW_VAULT", null, null, null,
                "0000000002", "bob@example.com", "Bob", new BigDecimal("500000"));
        when(processedEventRepository.existsByEventIdAndConsumerGroup(eventId, CONSUMER_GROUP)).thenReturn(false);

        listener.consumeTransactionCompletedEvent(toRecord(event));

        ArgumentCaptor<BalanceUpdateEvent> captor = ArgumentCaptor.forClass(BalanceUpdateEvent.class);
        verify(emailService, times(1)).sendTransactionAlertEmail(captor.capture());
        assertEquals(TransactionDirection.CREDIT, captor.getValue().getTransactionDirection());
        assertEquals("bob@example.com", captor.getValue().getEmail());
    }

    @Test
    void consumeTransactionCompleted_withdrawalSkipsVaultAndSendsDebitOnly() {
        UUID eventId = UUID.randomUUID();
        TransactionCompletedEvent event = baseEvent(eventId, "WITHDRAWAL",
                "0000000001", "alice@example.com", "Alice", new BigDecimal("700000"),
                "BANK_NOW_VAULT", null, null, null);
        when(processedEventRepository.existsByEventIdAndConsumerGroup(eventId, CONSUMER_GROUP)).thenReturn(false);

        listener.consumeTransactionCompletedEvent(toRecord(event));

        ArgumentCaptor<BalanceUpdateEvent> captor = ArgumentCaptor.forClass(BalanceUpdateEvent.class);
        verify(emailService, times(1)).sendTransactionAlertEmail(captor.capture());
        assertEquals(TransactionDirection.DEBIT, captor.getValue().getTransactionDirection());
        assertEquals("alice@example.com", captor.getValue().getEmail());
    }

    @Test
    void consumeTransactionCompleted_skipsDuplicateEventId() {
        UUID eventId = UUID.randomUUID();
        TransactionCompletedEvent event = baseEvent(eventId, "TRANSFER",
                "0000000001", "alice@example.com", "Alice", new BigDecimal("700000"),
                "0000000002", "bob@example.com", "Bob", new BigDecimal("500000"));
        when(processedEventRepository.existsByEventIdAndConsumerGroup(eventId, CONSUMER_GROUP)).thenReturn(true);

        listener.consumeTransactionCompletedEvent(toRecord(event));

        verifyNoInteractions(emailService);
        verify(processedEventRepository, never()).save(any());
    }

    private TransactionCompletedEvent baseEvent(
            UUID eventId, String type,
            String fromAccount, String fromEmail, String fromName, BigDecimal fromBalance,
            String toAccount, String toEmail, String toName, BigDecimal toBalance) {

        return TransactionCompletedEvent.builder()
                .eventId(eventId)
                .occurredAt(Instant.now())
                .eventType("banking.transaction.completed")
                .eventVersion(1)
                .aggregateId("TXN-1")
                .transactionReference("TXN-1")
                .transactionType(type)
                .fromAccountNumber(fromAccount)
                .fromEmail(fromEmail)
                .fromFirstName(fromName)
                .fromCurrentBalance(fromBalance)
                .toAccountNumber(toAccount)
                .toEmail(toEmail)
                .toFirstName(toName)
                .toCurrentBalance(toBalance)
                .amount(new BigDecimal("300000"))
                .currency("VND")
                .status("SUCCESS")
                .description("Test")
                .correlationId("corr-1")
                .build();
    }

    private ConsumerRecord<String, String> toRecord(TransactionCompletedEvent event) {
        String json = objectMapper.writeValueAsString(event);
        return new ConsumerRecord<>("banking.transaction.completed.v1", 0, 0L, event.getTransactionReference(), json);
    }
}
