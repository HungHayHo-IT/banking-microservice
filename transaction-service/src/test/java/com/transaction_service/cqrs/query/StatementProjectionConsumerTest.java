package com.transaction_service.cqrs.query;

import com.transaction_service.enums.TransactionDirection;
import com.transaction_service.enums.TransactionType;
import com.transaction_service.kafka.dto.TransactionCompletedEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.StringRedisTemplate;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class StatementProjectionConsumerTest {

    private static final String TOPIC = "banking.transaction.completed.v1";
    private static final String CONSUMER_GROUP = "transaction-statement-projection-v1";

    @Mock
    private AccountStatementViewRepository accountStatementViewRepository;

    @Mock
    private DailyAccountSummaryViewRepository dailyAccountSummaryViewRepository;

    @Mock
    private ProcessedEventRepository processedEventRepository;

    @Mock
    private StringRedisTemplate stringRedisTemplate;

    private ObjectMapper objectMapper;
    private StatementProjectionConsumer consumer;

    @BeforeEach
    void setUp() {
        objectMapper = JsonMapper.builder().build();
        consumer = new StatementProjectionConsumer(
                accountStatementViewRepository,
                dailyAccountSummaryViewRepository,
                processedEventRepository,
                stringRedisTemplate,
                objectMapper,
                CONSUMER_GROUP
        );
    }

    @Test
    void consumeTransfer_createsTwoStatementsTwoSummariesEvictsBothCachesAndSavesProcessedEvent() {
        UUID eventId = UUID.randomUUID();
        Instant occurredAt = Instant.parse("2026-12-29T05:00:00Z");
        TransactionCompletedEvent event = TransactionCompletedEvent.builder()
                .eventId(eventId)
                .transactionReference("TRF-1001")
                .transactionType("TRANSFER")
                .fromAccountNumber("1111")
                .fromCurrentBalance(new BigDecimal("900000"))
                .toAccountNumber("2222")
                .toCurrentBalance(new BigDecimal("1100000"))
                .amount(new BigDecimal("100000"))
                .currency("VND")
                .status("SUCCESS")
                .description("Rent")
                .occurredAt(occurredAt)
                .build();

        when(processedEventRepository.existsByEventIdAndConsumerGroup(eventId, CONSUMER_GROUP)).thenReturn(false);
        when(accountStatementViewRepository.existsByTransactionReferenceAndAccountNumberAndDirection(any(), any(), any()))
                .thenReturn(false);
        when(dailyAccountSummaryViewRepository.findByAccountNumberAndSummaryDateForUpdate(any(), any()))
                .thenReturn(Optional.empty());

        consumer.consumeTransactionCompleted(recordFor("TRF-1001", event));

        ArgumentCaptor<AccountStatementView> stmtCaptor = ArgumentCaptor.forClass(AccountStatementView.class);
        verify(accountStatementViewRepository, times(2)).save(stmtCaptor.capture());
        List<AccountStatementView> savedStmts = stmtCaptor.getAllValues();

        assertEquals("1111", savedStmts.get(0).getAccountNumber());
        assertEquals("2222", savedStmts.get(0).getCounterpartyAccountNumber());
        assertEquals(TransactionDirection.DEBIT, savedStmts.get(0).getDirection());
        assertEquals(TransactionType.TRANSFER, savedStmts.get(0).getTransactionType());
        assertEquals(new BigDecimal("900000"), savedStmts.get(0).getBalanceAfter());

        assertEquals("2222", savedStmts.get(1).getAccountNumber());
        assertEquals("1111", savedStmts.get(1).getCounterpartyAccountNumber());
        assertEquals(TransactionDirection.CREDIT, savedStmts.get(1).getDirection());
        assertEquals(new BigDecimal("1100000"), savedStmts.get(1).getBalanceAfter());

        ArgumentCaptor<DailyAccountSummaryView> summaryCaptor = ArgumentCaptor.forClass(DailyAccountSummaryView.class);
        verify(dailyAccountSummaryViewRepository, times(2)).save(summaryCaptor.capture());
        List<DailyAccountSummaryView> savedSummaries = summaryCaptor.getAllValues();

        assertEquals("1111", savedSummaries.get(0).getAccountNumber());
        assertEquals(new BigDecimal("100000"), savedSummaries.get(0).getTotalDebit());
        assertEquals(BigDecimal.ZERO, savedSummaries.get(0).getTotalCredit());
        assertEquals(1L, savedSummaries.get(0).getTransactionCount());
        assertEquals(new BigDecimal("900000"), savedSummaries.get(0).getLastBalance());

        assertEquals("2222", savedSummaries.get(1).getAccountNumber());
        assertEquals(new BigDecimal("100000"), savedSummaries.get(1).getTotalCredit());
        assertEquals(BigDecimal.ZERO, savedSummaries.get(1).getTotalDebit());
        assertEquals(1L, savedSummaries.get(1).getTransactionCount());
        assertEquals(new BigDecimal("1100000"), savedSummaries.get(1).getLastBalance());

        verify(stringRedisTemplate).delete("statement:summary:1111");
        verify(stringRedisTemplate).delete("statement:summary:2222");

        ArgumentCaptor<ProcessedEvent> processedCaptor = ArgumentCaptor.forClass(ProcessedEvent.class);
        verify(processedEventRepository).save(processedCaptor.capture());
        assertEquals(eventId, processedCaptor.getValue().getEventId());
        assertEquals(CONSUMER_GROUP, processedCaptor.getValue().getConsumerGroup());
    }

    @Test
    void consumeDeposit_skipsVaultAndCreatesSingleCreditEntry() {
        UUID eventId = UUID.randomUUID();
        TransactionCompletedEvent event = TransactionCompletedEvent.builder()
                .eventId(eventId)
                .transactionReference("DEP-2001")
                .transactionType("DEPOSIT")
                .fromAccountNumber("BANK_NOW_VAULT")
                .toAccountNumber("2222")
                .toCurrentBalance(new BigDecimal("500000"))
                .amount(new BigDecimal("500000"))
                .currency("VND")
                .status("SUCCESS")
                .occurredAt(Instant.parse("2026-12-29T06:00:00Z"))
                .build();

        when(processedEventRepository.existsByEventIdAndConsumerGroup(eventId, CONSUMER_GROUP)).thenReturn(false);
        when(accountStatementViewRepository.existsByTransactionReferenceAndAccountNumberAndDirection(
                "DEP-2001", "2222", TransactionDirection.CREDIT)).thenReturn(false);
        when(dailyAccountSummaryViewRepository.findByAccountNumberAndSummaryDateForUpdate(eq("2222"), any()))
                .thenReturn(Optional.empty());

        consumer.consumeTransactionCompleted(recordFor("DEP-2001", event));

        ArgumentCaptor<AccountStatementView> stmtCaptor = ArgumentCaptor.forClass(AccountStatementView.class);
        verify(accountStatementViewRepository, times(1)).save(stmtCaptor.capture());
        assertEquals("2222", stmtCaptor.getValue().getAccountNumber());
        assertEquals(TransactionDirection.CREDIT, stmtCaptor.getValue().getDirection());

        ArgumentCaptor<DailyAccountSummaryView> summaryCaptor = ArgumentCaptor.forClass(DailyAccountSummaryView.class);
        verify(dailyAccountSummaryViewRepository, times(1)).save(summaryCaptor.capture());
        assertEquals(new BigDecimal("500000"), summaryCaptor.getValue().getTotalCredit());
        assertEquals(BigDecimal.ZERO, summaryCaptor.getValue().getTotalDebit());

        verify(stringRedisTemplate).delete("statement:summary:2222");
        verify(stringRedisTemplate, never()).delete("statement:summary:BANK_NOW_VAULT");
    }

    @Test
    void consumeWithdrawal_skipsVaultAndCreatesSingleDebitEntry() {
        UUID eventId = UUID.randomUUID();
        TransactionCompletedEvent event = TransactionCompletedEvent.builder()
                .eventId(eventId)
                .transactionReference("WDR-3001")
                .transactionType("WITHDRAWAL")
                .fromAccountNumber("1111")
                .fromCurrentBalance(new BigDecimal("300000"))
                .toAccountNumber("BANK_NOW_VAULT")
                .amount(new BigDecimal("200000"))
                .currency("VND")
                .status("SUCCESS")
                .occurredAt(Instant.parse("2026-12-29T07:00:00Z"))
                .build();

        when(processedEventRepository.existsByEventIdAndConsumerGroup(eventId, CONSUMER_GROUP)).thenReturn(false);
        when(accountStatementViewRepository.existsByTransactionReferenceAndAccountNumberAndDirection(
                "WDR-3001", "1111", TransactionDirection.DEBIT)).thenReturn(false);
        when(dailyAccountSummaryViewRepository.findByAccountNumberAndSummaryDateForUpdate(eq("1111"), any()))
                .thenReturn(Optional.empty());

        consumer.consumeTransactionCompleted(recordFor("WDR-3001", event));

        ArgumentCaptor<AccountStatementView> stmtCaptor = ArgumentCaptor.forClass(AccountStatementView.class);
        verify(accountStatementViewRepository, times(1)).save(stmtCaptor.capture());
        assertEquals("1111", stmtCaptor.getValue().getAccountNumber());
        assertEquals(TransactionDirection.DEBIT, stmtCaptor.getValue().getDirection());

        ArgumentCaptor<DailyAccountSummaryView> summaryCaptor = ArgumentCaptor.forClass(DailyAccountSummaryView.class);
        verify(dailyAccountSummaryViewRepository, times(1)).save(summaryCaptor.capture());
        assertEquals(new BigDecimal("200000"), summaryCaptor.getValue().getTotalDebit());
        assertEquals(BigDecimal.ZERO, summaryCaptor.getValue().getTotalCredit());

        verify(stringRedisTemplate).delete("statement:summary:1111");
        verify(stringRedisTemplate, never()).delete("statement:summary:BANK_NOW_VAULT");
    }

    @Test
    void consumeDuplicateEventId_skipsAllWritesAndRedis() {
        UUID eventId = UUID.randomUUID();
        TransactionCompletedEvent event = TransactionCompletedEvent.builder()
                .eventId(eventId)
                .transactionReference("TRF-DUP")
                .transactionType("TRANSFER")
                .fromAccountNumber("1111")
                .toAccountNumber("2222")
                .amount(new BigDecimal("50000"))
                .build();

        when(processedEventRepository.existsByEventIdAndConsumerGroup(eventId, CONSUMER_GROUP)).thenReturn(true);

        consumer.consumeTransactionCompleted(recordFor("TRF-DUP", event));

        verifyNoInteractions(accountStatementViewRepository);
        verifyNoInteractions(dailyAccountSummaryViewRepository);
        verifyNoInteractions(stringRedisTemplate);
        verify(processedEventRepository, never()).save(any());
    }

    @Test
    void consumeEvent_accumulatesExistingDailySummary() {
        UUID eventId = UUID.randomUUID();
        Instant occurredAt = Instant.parse("2026-12-29T08:00:00Z");
        LocalDate expectedDate = LocalDateTime.ofInstant(occurredAt, ZoneId.systemDefault()).toLocalDate();

        DailyAccountSummaryView existing = DailyAccountSummaryView.builder()
                .id(10L)
                .accountNumber("2222")
                .summaryDate(expectedDate)
                .totalCredit(new BigDecimal("100000"))
                .totalDebit(new BigDecimal("30000"))
                .transactionCount(2L)
                .lastBalance(new BigDecimal("70000"))
                .updatedAt(LocalDateTime.now().minusHours(1))
                .build();

        TransactionCompletedEvent event = TransactionCompletedEvent.builder()
                .eventId(eventId)
                .transactionReference("DEP-4001")
                .transactionType("DEPOSIT")
                .fromAccountNumber("BANK_NOW_VAULT")
                .toAccountNumber("2222")
                .toCurrentBalance(new BigDecimal("120000"))
                .amount(new BigDecimal("50000"))
                .occurredAt(occurredAt)
                .build();

        when(processedEventRepository.existsByEventIdAndConsumerGroup(eventId, CONSUMER_GROUP)).thenReturn(false);
        when(accountStatementViewRepository.existsByTransactionReferenceAndAccountNumberAndDirection(
                "DEP-4001", "2222", TransactionDirection.CREDIT)).thenReturn(false);
        when(dailyAccountSummaryViewRepository.findByAccountNumberAndSummaryDateForUpdate("2222", expectedDate))
                .thenReturn(Optional.of(existing));

        consumer.consumeTransactionCompleted(recordFor("DEP-4001", event));

        assertEquals(new BigDecimal("150000"), existing.getTotalCredit());
        assertEquals(new BigDecimal("30000"), existing.getTotalDebit());
        assertEquals(3L, existing.getTransactionCount());
        assertEquals(new BigDecimal("120000"), existing.getLastBalance());
        verify(dailyAccountSummaryViewRepository).save(existing);
    }

    @Test
    void consumeEvent_swallowsRedisEvictionFailure() {
        UUID eventId = UUID.randomUUID();
        TransactionCompletedEvent event = TransactionCompletedEvent.builder()
                .eventId(eventId)
                .transactionReference("DEP-5001")
                .transactionType("DEPOSIT")
                .fromAccountNumber("BANK_NOW_VAULT")
                .toAccountNumber("2222")
                .toCurrentBalance(new BigDecimal("50000"))
                .amount(new BigDecimal("50000"))
                .occurredAt(Instant.parse("2026-12-29T09:00:00Z"))
                .build();

        when(processedEventRepository.existsByEventIdAndConsumerGroup(eventId, CONSUMER_GROUP)).thenReturn(false);
        when(accountStatementViewRepository.existsByTransactionReferenceAndAccountNumberAndDirection(
                "DEP-5001", "2222", TransactionDirection.CREDIT)).thenReturn(false);
        when(dailyAccountSummaryViewRepository.findByAccountNumberAndSummaryDateForUpdate(eq("2222"), any()))
                .thenReturn(Optional.empty());
        doThrow(new RuntimeException("redis down")).when(stringRedisTemplate).delete("statement:summary:2222");

        consumer.consumeTransactionCompleted(recordFor("DEP-5001", event));

        verify(accountStatementViewRepository).save(any(AccountStatementView.class));
        verify(dailyAccountSummaryViewRepository).save(any(DailyAccountSummaryView.class));
        verify(processedEventRepository).save(any(ProcessedEvent.class));
    }

    @Test
    void consumeInvalidJson_throwsSoRetryableTopicRoutesToDlt() {
        ConsumerRecord<String, String> record = new ConsumerRecord<>(TOPIC, 0, 0L, "BAD", "{not-json");

        assertThrows(RuntimeException.class, () -> consumer.consumeTransactionCompleted(record));
        verifyNoInteractions(accountStatementViewRepository);
        verifyNoInteractions(dailyAccountSummaryViewRepository);
    }

    private ConsumerRecord<String, String> recordFor(String key, TransactionCompletedEvent event) {
        String json = objectMapper.writeValueAsString(event);
        return new ConsumerRecord<>(TOPIC, 0, 0L, key, json);
    }
}
