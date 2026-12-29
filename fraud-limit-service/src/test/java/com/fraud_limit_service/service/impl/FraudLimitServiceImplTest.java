package com.fraud_limit_service.service.impl;

import com.fraud_limit_service.config.FraudDefaultProperties;
import com.fraud_limit_service.entity.AccountLimitPolicy;
import com.fraud_limit_service.entity.DailyLimitUsage;
import com.fraud_limit_service.entity.FraudCheckRecord;
import com.fraud_limit_service.entity.ProcessedEvent;
import com.fraud_limit_service.enums.FraudDecision;
import com.fraud_limit_service.kafka.dto.FraudSagaCommand;
import com.fraud_limit_service.kafka.dto.TransferSagaReply;
import com.fraud_limit_service.kafka.service.FraudEventPublisher;
import com.fraud_limit_service.repository.AccountLimitPolicyRepository;
import com.fraud_limit_service.repository.DailyLimitUsageRepository;
import com.fraud_limit_service.repository.FraudCheckRecordRepository;
import com.fraud_limit_service.repository.ProcessedEventRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class FraudLimitServiceImplTest {

    private static final String CONSUMER_GROUP = "fraud-limit-group";
    private static final String ACCOUNT_NUMBER = "0000000001";

    @Mock
    private AccountLimitPolicyRepository policyRepository;
    @Mock
    private DailyLimitUsageRepository dailyUsageRepository;
    @Mock
    private FraudCheckRecordRepository checkRecordRepository;
    @Mock
    private ProcessedEventRepository processedEventRepository;
    @Mock
    private FraudEventPublisher eventPublisher;

    private FraudLimitServiceImpl service;
    private UUID sagaId;

    @BeforeEach
    void setUp() {
        FraudDefaultProperties defaults = new FraudDefaultProperties();
        defaults.setPerTransactionLimit(new BigDecimal("50000000"));
        defaults.setDailyLimit(new BigDecimal("200000000"));
        defaults.setMaxTxPerWindow(5);
        defaults.setWindowMinutes(5);

        service = new FraudLimitServiceImpl(
                policyRepository,
                dailyUsageRepository,
                checkRecordRepository,
                processedEventRepository,
                defaults,
                eventPublisher
        );
        sagaId = UUID.randomUUID();
    }

    @Test
    void validate_approvesAndReservesDailyLimit() {
        FraudSagaCommand cmd = command(FraudLimitServiceImpl.CMD_VALIDATE_FRAUD_LIMIT, "TRF-1", new BigDecimal("10000000"));
        DailyLimitUsage usage = DailyLimitUsage.builder()
                .accountNumber(ACCOUNT_NUMBER)
                .usageDate(LocalDate.now())
                .usedAmount(new BigDecimal("20000000"))
                .txCount(1)
                .updatedAt(LocalDateTime.now())
                .build();

        when(processedEventRepository.existsByEventIdAndConsumerGroup(cmd.getEventId(), CONSUMER_GROUP)).thenReturn(false);
        when(checkRecordRepository.findByTransactionReference("TRF-1")).thenReturn(Optional.empty());
        when(policyRepository.findByAccountNumber(ACCOUNT_NUMBER)).thenReturn(Optional.empty());
        when(checkRecordRepository.countByAccountNumberAndDecisionAndCreatedAtAfter(
                eq(ACCOUNT_NUMBER), eq(FraudDecision.APPROVED), any(LocalDateTime.class))).thenReturn(1L);
        when(dailyUsageRepository.findByAccountNumberAndUsageDateForUpdate(eq(ACCOUNT_NUMBER), any(LocalDate.class)))
                .thenReturn(Optional.of(usage));

        service.handleSagaCommand(cmd, CONSUMER_GROUP);

        assertEquals(new BigDecimal("30000000"), usage.getUsedAmount());
        assertEquals(2, usage.getTxCount());
        verify(dailyUsageRepository).save(usage);
        verify(checkRecordRepository).save(argThat(r -> r.getDecision() == FraudDecision.APPROVED));
        verify(processedEventRepository).save(any(ProcessedEvent.class));

        TransferSagaReply reply = captureReply();
        assertTrue(reply.isSuccess());
        assertEquals(FraudLimitServiceImpl.REPLY_FRAUD_APPROVED, reply.getReplyType());
    }

    @Test
    void validate_rejectsWhenBlacklisted() {
        FraudSagaCommand cmd = command(FraudLimitServiceImpl.CMD_VALIDATE_FRAUD_LIMIT, "TRF-2", new BigDecimal("100000"));
        AccountLimitPolicy policy = AccountLimitPolicy.builder()
                .accountNumber(ACCOUNT_NUMBER)
                .perTransactionLimit(new BigDecimal("50000000"))
                .dailyLimit(new BigDecimal("200000000"))
                .maxTxPerWindow(5)
                .windowMinutes(5)
                .blacklisted(true)
                .blacklistReason("Suspected fraud")
                .build();

        when(processedEventRepository.existsByEventIdAndConsumerGroup(cmd.getEventId(), CONSUMER_GROUP)).thenReturn(false);
        when(checkRecordRepository.findByTransactionReference("TRF-2")).thenReturn(Optional.empty());
        when(policyRepository.findByAccountNumber(ACCOUNT_NUMBER)).thenReturn(Optional.of(policy));

        service.handleSagaCommand(cmd, CONSUMER_GROUP);

        // Bị chặn ở blacklist thì không được khóa hay cộng hạn mức ngày
        verifyNoInteractions(dailyUsageRepository);
        TransferSagaReply reply = captureReply();
        assertFalse(reply.isSuccess());
        assertEquals(FraudLimitServiceImpl.REPLY_FRAUD_REJECTED, reply.getReplyType());
        assertEquals("ACCOUNT_BLACKLISTED", reply.getReason());
    }

    @Test
    void validate_rejectsWhenPerTransactionLimitExceeded() {
        FraudSagaCommand cmd = command(FraudLimitServiceImpl.CMD_VALIDATE_FRAUD_LIMIT, "TRF-3", new BigDecimal("60000000"));
        when(processedEventRepository.existsByEventIdAndConsumerGroup(cmd.getEventId(), CONSUMER_GROUP)).thenReturn(false);
        when(checkRecordRepository.findByTransactionReference("TRF-3")).thenReturn(Optional.empty());
        when(policyRepository.findByAccountNumber(ACCOUNT_NUMBER)).thenReturn(Optional.empty());

        service.handleSagaCommand(cmd, CONSUMER_GROUP);

        verifyNoInteractions(dailyUsageRepository);
        TransferSagaReply reply = captureReply();
        assertFalse(reply.isSuccess());
        assertEquals(FraudLimitServiceImpl.REPLY_FRAUD_REJECTED, reply.getReplyType());
        assertEquals("PER_TX_LIMIT_EXCEEDED", reply.getReason());
    }

    @Test
    void validate_rejectsWhenVelocityExceeded() {
        FraudSagaCommand cmd = command(FraudLimitServiceImpl.CMD_VALIDATE_FRAUD_LIMIT, "TRF-4", new BigDecimal("100000"));
        when(processedEventRepository.existsByEventIdAndConsumerGroup(cmd.getEventId(), CONSUMER_GROUP)).thenReturn(false);
        when(checkRecordRepository.findByTransactionReference("TRF-4")).thenReturn(Optional.empty());
        when(policyRepository.findByAccountNumber(ACCOUNT_NUMBER)).thenReturn(Optional.empty());
        when(checkRecordRepository.countByAccountNumberAndDecisionAndCreatedAtAfter(
                eq(ACCOUNT_NUMBER), eq(FraudDecision.APPROVED), any(LocalDateTime.class))).thenReturn(5L);

        service.handleSagaCommand(cmd, CONSUMER_GROUP);

        verifyNoInteractions(dailyUsageRepository);
        TransferSagaReply reply = captureReply();
        assertFalse(reply.isSuccess());
        assertEquals(FraudLimitServiceImpl.REPLY_FRAUD_REJECTED, reply.getReplyType());
        assertEquals("VELOCITY_LIMIT_EXCEEDED", reply.getReason());
    }

    @Test
    void validate_rejectsWhenDailyLimitExceeded() {
        FraudSagaCommand cmd = command(FraudLimitServiceImpl.CMD_VALIDATE_FRAUD_LIMIT, "TRF-5", new BigDecimal("30000000"));
        DailyLimitUsage usage = DailyLimitUsage.builder()
                .accountNumber(ACCOUNT_NUMBER)
                .usageDate(LocalDate.now())
                .usedAmount(new BigDecimal("180000000"))
                .txCount(4)
                .updatedAt(LocalDateTime.now())
                .build();

        when(processedEventRepository.existsByEventIdAndConsumerGroup(cmd.getEventId(), CONSUMER_GROUP)).thenReturn(false);
        when(checkRecordRepository.findByTransactionReference("TRF-5")).thenReturn(Optional.empty());
        when(policyRepository.findByAccountNumber(ACCOUNT_NUMBER)).thenReturn(Optional.empty());
        when(checkRecordRepository.countByAccountNumberAndDecisionAndCreatedAtAfter(
                eq(ACCOUNT_NUMBER), eq(FraudDecision.APPROVED), any(LocalDateTime.class))).thenReturn(2L);
        when(dailyUsageRepository.findByAccountNumberAndUsageDateForUpdate(eq(ACCOUNT_NUMBER), any(LocalDate.class)))
                .thenReturn(Optional.of(usage));

        service.handleSagaCommand(cmd, CONSUMER_GROUP);

        assertEquals(new BigDecimal("180000000"), usage.getUsedAmount());
        verify(dailyUsageRepository, never()).save(any());
        TransferSagaReply reply = captureReply();
        assertFalse(reply.isSuccess());
        assertEquals(FraudLimitServiceImpl.REPLY_FRAUD_REJECTED, reply.getReplyType());
        assertEquals("DAILY_LIMIT_EXCEEDED", reply.getReason());
    }

    @Test
    void validate_isIdempotentWhenReferenceAlreadyApproved() {
        FraudSagaCommand cmd = command(FraudLimitServiceImpl.CMD_VALIDATE_FRAUD_LIMIT, "TRF-6", new BigDecimal("100000"));
        FraudCheckRecord existing = FraudCheckRecord.builder()
                .transactionReference("TRF-6")
                .decision(FraudDecision.APPROVED)
                .build();

        when(processedEventRepository.existsByEventIdAndConsumerGroup(cmd.getEventId(), CONSUMER_GROUP)).thenReturn(false);
        when(checkRecordRepository.findByTransactionReference("TRF-6")).thenReturn(Optional.of(existing));

        service.handleSagaCommand(cmd, CONSUMER_GROUP);

        verifyNoInteractions(policyRepository, dailyUsageRepository);
        TransferSagaReply reply = captureReply();
        assertTrue(reply.isSuccess());
        assertEquals(FraudLimitServiceImpl.REPLY_FRAUD_APPROVED, reply.getReplyType());
    }

    @Test
    void compensate_refundsDailyUsageAndMarksCompensated() {
        LocalDate usageDate = LocalDate.now().minusDays(1);
        FraudSagaCommand cmd = command(FraudLimitServiceImpl.CMD_COMPENSATE_DAILY_LIMIT, "TRF-7", new BigDecimal("10000000"));
        cmd.setReason("DESTINATION_ACCOUNT_NOT_ACTIVE");

        FraudCheckRecord record = FraudCheckRecord.builder()
                .transactionReference("TRF-7")
                .accountNumber(ACCOUNT_NUMBER)
                .amount(new BigDecimal("10000000"))
                .usageDate(usageDate)
                .decision(FraudDecision.APPROVED)
                .build();
        DailyLimitUsage usage = DailyLimitUsage.builder()
                .accountNumber(ACCOUNT_NUMBER)
                .usageDate(usageDate)
                .usedAmount(new BigDecimal("25000000"))
                .txCount(2)
                .build();

        when(processedEventRepository.existsByEventIdAndConsumerGroup(cmd.getEventId(), CONSUMER_GROUP)).thenReturn(false);
        when(checkRecordRepository.findByTransactionReference("TRF-7")).thenReturn(Optional.of(record));
        when(dailyUsageRepository.findByAccountNumberAndUsageDateForUpdate(ACCOUNT_NUMBER, usageDate))
                .thenReturn(Optional.of(usage));

        service.handleSagaCommand(cmd, CONSUMER_GROUP);

        // Kiểm tra hoàn đúng về usageDate cũ (qua ngày mới vẫn hoàn chính xác)
        assertEquals(new BigDecimal("15000000"), usage.getUsedAmount());
        assertEquals(1, usage.getTxCount());
        assertEquals(FraudDecision.COMPENSATED, record.getDecision());
        assertEquals("DESTINATION_ACCOUNT_NOT_ACTIVE", record.getReason());

        TransferSagaReply reply = captureReply();
        assertTrue(reply.isSuccess());
        assertEquals(FraudLimitServiceImpl.REPLY_LIMIT_COMPENSATED, reply.getReplyType());
    }

    @Test
    void compensate_isIdempotentWhenAlreadyCompensatedOrMissing() {
        FraudSagaCommand missingCmd = command(FraudLimitServiceImpl.CMD_COMPENSATE_DAILY_LIMIT, "TRF-8", new BigDecimal("100000"));
        when(processedEventRepository.existsByEventIdAndConsumerGroup(missingCmd.getEventId(), CONSUMER_GROUP)).thenReturn(false);
        when(checkRecordRepository.findByTransactionReference("TRF-8")).thenReturn(Optional.empty());

        service.handleSagaCommand(missingCmd, CONSUMER_GROUP);

        verifyNoInteractions(dailyUsageRepository);
        TransferSagaReply reply = captureReply();
        assertTrue(reply.isSuccess());
        assertEquals(FraudLimitServiceImpl.REPLY_LIMIT_COMPENSATED, reply.getReplyType());
    }

    @Test
    void handleSagaCommand_skipsDuplicateEventId() {
        FraudSagaCommand cmd = command(FraudLimitServiceImpl.CMD_VALIDATE_FRAUD_LIMIT, "TRF-DUP", new BigDecimal("100000"));
        when(processedEventRepository.existsByEventIdAndConsumerGroup(cmd.getEventId(), CONSUMER_GROUP)).thenReturn(true);

        service.handleSagaCommand(cmd, CONSUMER_GROUP);

        verifyNoInteractions(checkRecordRepository, policyRepository, dailyUsageRepository, eventPublisher);
        verify(processedEventRepository, never()).save(any());
    }

    private FraudSagaCommand command(String type, String ref, BigDecimal amount) {
        return FraudSagaCommand.builder()
                .eventId(UUID.randomUUID())
                .commandType(type)
                .sagaId(sagaId)
                .transactionReference(ref)
                .fromAccountNumber(ACCOUNT_NUMBER)
                .toAccountNumber("0000000002")
                .amount(amount)
                .currency("VND")
                .correlationId("corr-1")
                .occurredAt(Instant.now())
                .build();
    }

    private TransferSagaReply captureReply() {
        ArgumentCaptor<TransferSagaReply> captor = ArgumentCaptor.forClass(TransferSagaReply.class);
        verify(eventPublisher).publishSagaReply(captor.capture());
        return captor.getValue();
    }
}
