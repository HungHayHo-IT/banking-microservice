package com.fraud_limit_service.service.impl;

import com.fraud_limit_service.config.FraudDefaultProperties;
import com.fraud_limit_service.dto.AccountLimitStatusDTO;
import com.fraud_limit_service.dto.ApiResponse;
import com.fraud_limit_service.dto.FraudCheckRecordDTO;
import com.fraud_limit_service.dto.UpdateLimitPolicyRequest;
import com.fraud_limit_service.entity.AccountLimitPolicy;
import com.fraud_limit_service.entity.DailyLimitUsage;
import com.fraud_limit_service.entity.FraudCheckRecord;
import com.fraud_limit_service.entity.ProcessedEvent;
import com.fraud_limit_service.enums.FraudDecision;
import com.fraud_limit_service.exception.BadRequestException;
import com.fraud_limit_service.kafka.dto.FraudSagaCommand;
import com.fraud_limit_service.kafka.dto.TransferSagaReply;
import com.fraud_limit_service.kafka.service.FraudEventPublisher;
import com.fraud_limit_service.repository.AccountLimitPolicyRepository;
import com.fraud_limit_service.repository.DailyLimitUsageRepository;
import com.fraud_limit_service.repository.FraudCheckRecordRepository;
import com.fraud_limit_service.repository.ProcessedEventRepository;
import com.fraud_limit_service.service.FraudLimitService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Service
@RequiredArgsConstructor
@Slf4j
public class FraudLimitServiceImpl implements FraudLimitService {

    public static final String CMD_VALIDATE_FRAUD_LIMIT = "VALIDATE_FRAUD_LIMIT";
    public static final String CMD_COMPENSATE_DAILY_LIMIT = "COMPENSATE_DAILY_LIMIT";

    public static final String REPLY_FRAUD_APPROVED = "FRAUD_APPROVED";
    public static final String REPLY_FRAUD_REJECTED = "FRAUD_REJECTED";
    public static final String REPLY_LIMIT_COMPENSATED = "LIMIT_COMPENSATED";

    private final AccountLimitPolicyRepository policyRepository;
    private final DailyLimitUsageRepository dailyUsageRepository;
    private final FraudCheckRecordRepository checkRecordRepository;
    private final ProcessedEventRepository processedEventRepository;
    private final FraudDefaultProperties defaults;
    private final FraudEventPublisher eventPublisher;

    @Override
    @Transactional
    public void handleSagaCommand(FraudSagaCommand command, String consumerGroup) {
        // Chống xử lý trùng event khi Kafka giao lại cùng một message
        if (command.getEventId() != null
                && processedEventRepository.existsByEventIdAndConsumerGroup(command.getEventId(), consumerGroup)) {
            log.warn("Duplicate FraudSagaCommand ignored. eventId={}, type={}, ref={}",
                    command.getEventId(), command.getCommandType(), command.getTransactionReference());
            return;
        }

        // 2 lệnh Saga chính: duyệt hạn mức/gian lận hoặc hoàn lại hạn mức ngày khi bước sau thất bại
        TransferSagaReply reply = switch (command.getCommandType()) {
            case CMD_VALIDATE_FRAUD_LIMIT -> validateAndReserveLimit(command);
            case CMD_COMPENSATE_DAILY_LIMIT -> compensateDailyLimit(command);
            default -> {
                log.warn("Unknown FraudSagaCommand type={}, ref={}",
                        command.getCommandType(), command.getTransactionReference());
                yield null;
            }
        };

        // Lưu eventId đã xử lý trước khi gửi reply về transaction-service
        if (command.getEventId() != null) {
            processedEventRepository.save(ProcessedEvent.builder()
                    .eventId(command.getEventId())
                    .consumerGroup(consumerGroup)
                    .processedAt(LocalDateTime.now())
                    .build());
        }

        if (reply != null) {
            eventPublisher.publishSagaReply(reply);
        }
    }

    // Bước 2 của Transfer Saga: kiểm tra blacklist -> hạn mức giao dịch -> velocity -> hạn mức ngày
    private TransferSagaReply validateAndReserveLimit(FraudSagaCommand cmd) {
        // Idempotent theo transactionReference: nếu giao dịch này đã từng được đánh giá thì trả lại kết quả cũ
        Optional<FraudCheckRecord> existingOpt =
                checkRecordRepository.findByTransactionReference(cmd.getTransactionReference());
        if (existingOpt.isPresent()) {
            FraudCheckRecord existing = existingOpt.get();
            log.info("Idempotent VALIDATE_FRAUD_LIMIT hit. ref={}, decision={}",
                    cmd.getTransactionReference(), existing.getDecision());
            if (existing.getDecision() == FraudDecision.APPROVED) {
                return buildReply(cmd, REPLY_FRAUD_APPROVED, true, null);
            }
            return buildReply(cmd, REPLY_FRAUD_REJECTED, false, existing.getReason());
        }

        if (cmd.getAmount() == null || cmd.getAmount().compareTo(BigDecimal.ZERO) <= 0) {
            return rejectAndRecord(cmd, LocalDate.now(), "INVALID_AMOUNT");
        }

        LocalDate today = LocalDate.now();
        LocalDateTime now = LocalDateTime.now();
        AccountLimitPolicy policy = resolveEffectivePolicy(cmd.getFromAccountNumber());

        // Kiểm tra theo thứ tự từ nhẹ đến nặng (luật rẻ trước, khóa DB sau để giảm tranh chấp)
        if (policy.isBlacklisted()) {
            return rejectAndRecord(cmd, today, "ACCOUNT_BLACKLISTED");
        }

        if (cmd.getAmount().compareTo(policy.getPerTransactionLimit()) > 0) {
            return rejectAndRecord(cmd, today, "PER_TX_LIMIT_EXCEEDED");
        }

        // Luật velocity: chặn tài khoản chuyển tiền quá nhiều lần trong một khung thời gian ngắn
        LocalDateTime windowStart = now.minusMinutes(policy.getWindowMinutes());
        long recentApprovedCount = checkRecordRepository.countByAccountNumberAndDecisionAndCreatedAtAfter(
                cmd.getFromAccountNumber(), FraudDecision.APPROVED, windowStart);
        if (recentApprovedCount >= policy.getMaxTxPerWindow()) {
            return rejectAndRecord(cmd, today, "VELOCITY_LIMIT_EXCEEDED");
        }

        // Khóa dòng hạn mức ngày (FOR UPDATE) trước khi cộng tiền để chặn 2 giao dịch song song vượt trần ngày
        DailyLimitUsage usage = dailyUsageRepository
                .findByAccountNumberAndUsageDateForUpdate(cmd.getFromAccountNumber(), today)
                .orElseGet(() -> DailyLimitUsage.builder()
                        .accountNumber(cmd.getFromAccountNumber())
                        .usageDate(today)
                        .usedAmount(BigDecimal.ZERO)
                        .txCount(0)
                        .updatedAt(now)
                        .build());

        BigDecimal projectedTotal = usage.getUsedAmount().add(cmd.getAmount());
        if (projectedTotal.compareTo(policy.getDailyLimit()) > 0) {
            return rejectAndRecord(cmd, today, "DAILY_LIMIT_EXCEEDED");
        }

        // Đạt tất cả quy tắc: ghi nhận tạm hạn mức ngày (nếu bước Settle lỗi sẽ có lệnh COMPENSATE hoàn lại)
        usage.setUsedAmount(projectedTotal);
        usage.setTxCount(usage.getTxCount() + 1);
        usage.setUpdatedAt(now);
        dailyUsageRepository.save(usage);

        checkRecordRepository.save(FraudCheckRecord.builder()
                .transactionReference(cmd.getTransactionReference())
                .accountNumber(cmd.getFromAccountNumber())
                .amount(cmd.getAmount())
                .usageDate(today)
                .decision(FraudDecision.APPROVED)
                .reason(null)
                .createdAt(now)
                .updatedAt(now)
                .build());

        log.info("Fraud/limit check approved. ref={}, account={}, amount={}, usedToday={}",
                cmd.getTransactionReference(), cmd.getFromAccountNumber(), cmd.getAmount(), projectedTotal);

        return buildReply(cmd, REPLY_FRAUD_APPROVED, true, null);
    }

    // Bước bù trừ (Compensation): hoàn lại hạn mức ngày khi bước Settle ở user-account-service thất bại
    private TransferSagaReply compensateDailyLimit(FraudSagaCommand cmd) {
        Optional<FraudCheckRecord> recordOpt =
                checkRecordRepository.findByTransactionReference(cmd.getTransactionReference());

        // Không có bản ghi hoặc không phải APPROVED (đã bị từ chối hoặc đã hoàn trước đó) -> vẫn trả thành công (idempotent)
        if (recordOpt.isEmpty() || recordOpt.get().getDecision() != FraudDecision.APPROVED) {
            log.info("Idempotent COMPENSATE_DAILY_LIMIT: nothing to refund for ref={}",
                    cmd.getTransactionReference());
            return buildReply(cmd, REPLY_LIMIT_COMPENSATED, true, null);
        }

        FraudCheckRecord record = recordOpt.get();
        LocalDateTime now = LocalDateTime.now();

        // Hoàn đúng về usageDate lúc duyệt (tránh sai ngày nếu giao dịch bắt đầu lúc 23:59 và lỗi lúc 00:01)
        dailyUsageRepository.findByAccountNumberAndUsageDateForUpdate(record.getAccountNumber(), record.getUsageDate())
                .ifPresent(usage -> {
                    BigDecimal refunded = usage.getUsedAmount().subtract(record.getAmount());
                    if (refunded.compareTo(BigDecimal.ZERO) < 0) {
                        refunded = BigDecimal.ZERO;
                    }
                    usage.setUsedAmount(refunded);
                    usage.setTxCount(Math.max(0, usage.getTxCount() - 1));
                    usage.setUpdatedAt(now);
                    dailyUsageRepository.save(usage);
                });

        record.setDecision(FraudDecision.COMPENSATED);
        record.setReason(cmd.getReason() != null ? cmd.getReason() : "SAGA_COMPENSATED");
        record.setUpdatedAt(now);
        checkRecordRepository.save(record);

        log.info("Daily limit refunded. ref={}, account={}, amount={}, usageDate={}",
                cmd.getTransactionReference(), record.getAccountNumber(), record.getAmount(), record.getUsageDate());

        return buildReply(cmd, REPLY_LIMIT_COMPENSATED, true, null);
    }

    @Override
    @Transactional(readOnly = true)
    public ApiResponse<AccountLimitStatusDTO> getPolicyStatus(String accountNumber) {
        AccountLimitPolicy policy = resolveEffectivePolicy(accountNumber);
        return new ApiResponse<>(HttpStatus.OK.value(), "Limit policy retrieved", toStatusDTO(policy));
    }

    @Override
    @Transactional
    public ApiResponse<AccountLimitStatusDTO> upsertPolicy(String accountNumber, UpdateLimitPolicyRequest request) {
        if (request.getPerTransactionLimit().compareTo(request.getDailyLimit()) > 0) {
            throw new BadRequestException("perTransactionLimit cannot exceed dailyLimit");
        }

        AccountLimitPolicy policy = policyRepository.findByAccountNumber(accountNumber)
                .orElseGet(() -> resolveEffectivePolicy(accountNumber));
        policy.setAccountNumber(accountNumber);
        policy.setPerTransactionLimit(request.getPerTransactionLimit());
        policy.setDailyLimit(request.getDailyLimit());
        policy.setMaxTxPerWindow(request.getMaxTxPerWindow());
        policy.setWindowMinutes(request.getWindowMinutes());
        policy.setUpdatedAt(LocalDateTime.now());

        AccountLimitPolicy saved = policyRepository.save(policy);
        return new ApiResponse<>(HttpStatus.OK.value(), "Limit policy updated", toStatusDTO(saved));
    }

    @Override
    @Transactional
    public ApiResponse<AccountLimitStatusDTO> blacklistAccount(String accountNumber, String reason) {
        AccountLimitPolicy policy = policyRepository.findByAccountNumber(accountNumber)
                .orElseGet(() -> resolveEffectivePolicy(accountNumber));
        policy.setBlacklisted(true);
        policy.setBlacklistReason(reason);
        policy.setUpdatedAt(LocalDateTime.now());

        AccountLimitPolicy saved = policyRepository.save(policy);
        log.warn("Account blacklisted. accountNumber={}, reason={}", accountNumber, reason);
        return new ApiResponse<>(HttpStatus.OK.value(), "Account blacklisted", toStatusDTO(saved));
    }

    @Override
    @Transactional
    public ApiResponse<AccountLimitStatusDTO> unblacklistAccount(String accountNumber) {
        AccountLimitPolicy policy = policyRepository.findByAccountNumber(accountNumber)
                .orElseGet(() -> resolveEffectivePolicy(accountNumber));
        policy.setBlacklisted(false);
        policy.setBlacklistReason(null);
        policy.setUpdatedAt(LocalDateTime.now());

        AccountLimitPolicy saved = policyRepository.save(policy);
        log.info("Account removed from blacklist. accountNumber={}", accountNumber);
        return new ApiResponse<>(HttpStatus.OK.value(), "Account removed from blacklist", toStatusDTO(saved));
    }

    @Override
    @Transactional(readOnly = true)
    public ApiResponse<List<FraudCheckRecordDTO>> getRecentChecks(String accountNumber) {
        List<FraudCheckRecordDTO> records = checkRecordRepository
                .findTop50ByAccountNumberOrderByCreatedAtDesc(accountNumber)
                .stream()
                .map(r -> FraudCheckRecordDTO.builder()
                        .id(r.getId())
                        .transactionReference(r.getTransactionReference())
                        .accountNumber(r.getAccountNumber())
                        .amount(r.getAmount())
                        .usageDate(r.getUsageDate())
                        .decision(r.getDecision())
                        .reason(r.getReason())
                        .createdAt(r.getCreatedAt())
                        .updatedAt(r.getUpdatedAt())
                        .build())
                .toList();

        return new ApiResponse<>(HttpStatus.OK.value(), "Fraud check history retrieved", records);
    }

    private TransferSagaReply rejectAndRecord(FraudSagaCommand cmd, LocalDate usageDate, String reason) {
        LocalDateTime now = LocalDateTime.now();
        checkRecordRepository.save(FraudCheckRecord.builder()
                .transactionReference(cmd.getTransactionReference())
                .accountNumber(cmd.getFromAccountNumber())
                .amount(cmd.getAmount() != null ? cmd.getAmount() : BigDecimal.ZERO)
                .usageDate(usageDate)
                .decision(FraudDecision.REJECTED)
                .reason(reason)
                .createdAt(now)
                .updatedAt(now)
                .build());

        log.warn("Fraud/limit check rejected. ref={}, account={}, reason={}",
                cmd.getTransactionReference(), cmd.getFromAccountNumber(), reason);

        return buildReply(cmd, REPLY_FRAUD_REJECTED, false, reason);
    }

    // Nếu tài khoản chưa có cấu hình riêng thì trả về policy mặc định trong bộ nhớ (không tự ghi rác vào DB)
    private AccountLimitPolicy resolveEffectivePolicy(String accountNumber) {
        return policyRepository.findByAccountNumber(accountNumber)
                .orElseGet(() -> AccountLimitPolicy.builder()
                        .accountNumber(accountNumber)
                        .perTransactionLimit(defaults.getPerTransactionLimit())
                        .dailyLimit(defaults.getDailyLimit())
                        .maxTxPerWindow(defaults.getMaxTxPerWindow())
                        .windowMinutes(defaults.getWindowMinutes())
                        .blacklisted(false)
                        .updatedAt(LocalDateTime.now())
                        .build());
    }

    private AccountLimitStatusDTO toStatusDTO(AccountLimitPolicy policy) {
        LocalDate today = LocalDate.now();
        Optional<DailyLimitUsage> usageOpt =
                dailyUsageRepository.findByAccountNumberAndUsageDate(policy.getAccountNumber(), today);

        BigDecimal usedToday = usageOpt.map(DailyLimitUsage::getUsedAmount).orElse(BigDecimal.ZERO);
        int txCount = usageOpt.map(DailyLimitUsage::getTxCount).orElse(0);
        BigDecimal remaining = policy.getDailyLimit().subtract(usedToday);
        if (remaining.compareTo(BigDecimal.ZERO) < 0) {
            remaining = BigDecimal.ZERO;
        }

        return AccountLimitStatusDTO.builder()
                .accountNumber(policy.getAccountNumber())
                .perTransactionLimit(policy.getPerTransactionLimit())
                .dailyLimit(policy.getDailyLimit())
                .maxTxPerWindow(policy.getMaxTxPerWindow())
                .windowMinutes(policy.getWindowMinutes())
                .blacklisted(policy.isBlacklisted())
                .blacklistReason(policy.getBlacklistReason())
                .usageDate(today)
                .usedToday(usedToday)
                .remainingDailyLimit(remaining)
                .todayTxCount(txCount)
                .build();
    }

    private TransferSagaReply buildReply(
            FraudSagaCommand cmd,
            String replyType,
            boolean success,
            String reason) {

        return TransferSagaReply.builder()
                .eventId(UUID.randomUUID())
                .sagaId(cmd.getSagaId())
                .transactionReference(cmd.getTransactionReference())
                .replyType(replyType)
                .success(success)
                .reason(reason)
                .correlationId(cmd.getCorrelationId())
                .occurredAt(Instant.now())
                .build();
    }
}
