package com.transaction_service.cqrs.query;

import com.transaction_service.enums.TransactionDirection;
import com.transaction_service.enums.TransactionType;
import com.transaction_service.kafka.dto.TransactionCompletedEvent;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.annotation.BackOff;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.ObjectMapper;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;

@Service
@Slf4j
public class StatementProjectionConsumer {

    public static final String SUMMARY_CACHE_KEY_PREFIX = "statement:summary:";
    private static final String VAULT_ACCOUNT = "BANK_NOW_VAULT";

    private final AccountStatementViewRepository accountStatementViewRepository;
    private final DailyAccountSummaryViewRepository dailyAccountSummaryViewRepository;
    private final ProcessedEventRepository processedEventRepository;
    private final StringRedisTemplate stringRedisTemplate;
    private final ObjectMapper objectMapper;
    private final String consumerGroup;

    public StatementProjectionConsumer(
            AccountStatementViewRepository accountStatementViewRepository,
            DailyAccountSummaryViewRepository dailyAccountSummaryViewRepository,
            ProcessedEventRepository processedEventRepository,
            StringRedisTemplate stringRedisTemplate,
            ObjectMapper objectMapper,
            @Value("${app.kafka.cqrs.statement-group-id:transaction-statement-projection-v1}") String consumerGroup
    ) {
        this.accountStatementViewRepository = accountStatementViewRepository;
        this.dailyAccountSummaryViewRepository = dailyAccountSummaryViewRepository;
        this.processedEventRepository = processedEventRepository;
        this.stringRedisTemplate = stringRedisTemplate;
        this.objectMapper = objectMapper;
        this.consumerGroup = consumerGroup;
    }

    @RetryableTopic(
            attempts = "4",
            backOff = @BackOff(delay = 1000, multiplier = 3.0),
            dltTopicSuffix = "-dlt"
    )
    @KafkaListener(
            topics = "${app.kafka.topics.transaction-completed}",
            groupId = "${app.kafka.cqrs.statement-group-id:transaction-statement-projection-v1}"
    )
    @Transactional
    public void consumeTransactionCompleted(ConsumerRecord<String, String> record) {
        log.info("Received TransactionCompletedEvent for statement projection. topic={}, partition={}, offset={}, key={}",
                record.topic(), record.partition(), record.offset(), record.key());

        TransactionCompletedEvent event = objectMapper.readValue(record.value(), TransactionCompletedEvent.class);

        if (event == null
                || event.getTransactionReference() == null || event.getTransactionReference().isBlank()
                || event.getAmount() == null
                || event.getTransactionType() == null || event.getTransactionType().isBlank()) {
            throw new IllegalArgumentException("Invalid TransactionCompletedEvent payload: missing required fields");
        }

        TransactionType transactionType = TransactionType.valueOf(event.getTransactionType().trim().toUpperCase());

        if (event.getEventId() != null
                && processedEventRepository.existsByEventIdAndConsumerGroup(event.getEventId(), consumerGroup)) {
            log.warn("Duplicate TransactionCompletedEvent ignored by projection consumer. eventId={}, ref={}",
                    event.getEventId(), event.getTransactionReference());
            return;
        }

        LocalDateTime occurredAt = event.getOccurredAt() != null
                ? LocalDateTime.ofInstant(event.getOccurredAt(), ZoneId.systemDefault())
                : LocalDateTime.now();
        LocalDate summaryDate = occurredAt.toLocalDate();
        String currency = (event.getCurrency() == null || event.getCurrency().isBlank()) ? "VND" : event.getCurrency();
        String status = (event.getStatus() == null || event.getStatus().isBlank()) ? "SUCCESS" : event.getStatus();

        projectSide(
                event.getFromAccountNumber(),
                event.getToAccountNumber(),
                TransactionDirection.DEBIT,
                event.getFromCurrentBalance(),
                event.getTransactionReference(),
                transactionType,
                event.getAmount(),
                currency,
                event.getDescription(),
                status,
                occurredAt,
                summaryDate
        );

        projectSide(
                event.getToAccountNumber(),
                event.getFromAccountNumber(),
                TransactionDirection.CREDIT,
                event.getToCurrentBalance(),
                event.getTransactionReference(),
                transactionType,
                event.getAmount(),
                currency,
                event.getDescription(),
                status,
                occurredAt,
                summaryDate
        );

        if (event.getEventId() != null) {
            processedEventRepository.save(ProcessedEvent.builder()
                    .eventId(event.getEventId())
                    .consumerGroup(consumerGroup)
                    .processedAt(LocalDateTime.now())
                    .build());
        }
    }

    private void projectSide(
            String accountNumber,
            String counterpartyAccountNumber,
            TransactionDirection direction,
            BigDecimal balanceAfter,
            String transactionReference,
            TransactionType transactionType,
            BigDecimal amount,
            String currency,
            String description,
            String status,
            LocalDateTime occurredAt,
            LocalDate summaryDate
    ) {
        if (accountNumber == null || accountNumber.isBlank() || VAULT_ACCOUNT.equalsIgnoreCase(accountNumber)) {
            return;
        }

        // Guard against duplicate rows or double-counting when an event is replayed with a new eventId
        if (accountStatementViewRepository.existsByTransactionReferenceAndAccountNumberAndDirection(
                transactionReference, accountNumber, direction)) {
            log.info("Statement projection already exists. ref={}, account={}, direction={}",
                    transactionReference, accountNumber, direction);
            return;
        }

        accountStatementViewRepository.save(AccountStatementView.builder()
                .transactionReference(transactionReference)
                .accountNumber(accountNumber)
                .counterpartyAccountNumber(counterpartyAccountNumber)
                .direction(direction)
                .transactionType(transactionType)
                .amount(amount)
                .currency(currency)
                .balanceAfter(balanceAfter)
                .description(description)
                .status(status)
                .occurredAt(occurredAt)
                .build());

        LocalDateTime now = LocalDateTime.now();
        DailyAccountSummaryView summary = dailyAccountSummaryViewRepository
                .findByAccountNumberAndSummaryDateForUpdate(accountNumber, summaryDate)
                .orElseGet(() -> DailyAccountSummaryView.builder()
                        .accountNumber(accountNumber)
                        .summaryDate(summaryDate)
                        .totalCredit(BigDecimal.ZERO)
                        .totalDebit(BigDecimal.ZERO)
                        .transactionCount(0L)
                        .updatedAt(now)
                        .build());

        if (direction == TransactionDirection.DEBIT) {
            summary.setTotalDebit(summary.getTotalDebit().add(amount));
        } else {
            summary.setTotalCredit(summary.getTotalCredit().add(amount));
        }
        summary.setTransactionCount(summary.getTransactionCount() + 1);
        if (balanceAfter != null) {
            summary.setLastBalance(balanceAfter);
        }
        summary.setUpdatedAt(now);
        dailyAccountSummaryViewRepository.save(summary);

        evictSummaryCache(accountNumber);
    }

    private void evictSummaryCache(String accountNumber) {
        String cacheKey = SUMMARY_CACHE_KEY_PREFIX + accountNumber;
        try {
            stringRedisTemplate.delete(cacheKey);
        } catch (RuntimeException ex) {
            log.warn("Failed to evict Redis summary cache. key={}, error={}", cacheKey, ex.getMessage());
        }
    }
}
