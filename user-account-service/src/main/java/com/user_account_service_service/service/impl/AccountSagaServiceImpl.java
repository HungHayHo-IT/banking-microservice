package com.user_account_service_service.service.impl;

import com.user_account_service_service.dto.AccountBalanceSnapshot;
import com.user_account_service_service.entity.Account;
import com.user_account_service_service.entity.AccountHold;
import com.user_account_service_service.entity.ProcessedEvent;
import com.user_account_service_service.enums.AccountHoldStatus;
import com.user_account_service_service.enums.AccountStatus;
import com.user_account_service_service.kafka.dto.AccountSagaCommand;
import com.user_account_service_service.kafka.dto.TransferSagaReply;
import com.user_account_service_service.kafka.service.AccountEventPublisher;
import com.user_account_service_service.repository.AccountHoldRepository;
import com.user_account_service_service.repository.AccountRepository;
import com.user_account_service_service.repository.ProcessedEventRepository;
import com.user_account_service_service.service.AccountSagaService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Service
@RequiredArgsConstructor
@Slf4j
public class AccountSagaServiceImpl implements AccountSagaService {

    public static final String CMD_RESERVE_FUNDS = "RESERVE_FUNDS";
    public static final String CMD_SETTLE_TRANSFER = "SETTLE_TRANSFER";
    public static final String CMD_RELEASE_FUNDS = "RELEASE_FUNDS";

    public static final String REPLY_FUNDS_RESERVED = "FUNDS_RESERVED";
    public static final String REPLY_FUNDS_RESERVE_FAILED = "FUNDS_RESERVE_FAILED";
    public static final String REPLY_TRANSFER_SETTLED = "TRANSFER_SETTLED";
    public static final String REPLY_TRANSFER_SETTLE_FAILED = "TRANSFER_SETTLE_FAILED";
    public static final String REPLY_FUNDS_RELEASED = "FUNDS_RELEASED";

    private final AccountRepository accountRepository;
    private final AccountHoldRepository accountHoldRepository;
    private final ProcessedEventRepository processedEventRepository;
    private final AccountEventPublisher eventPublisher;

    @Override
    @Transactional
    public void handleCommand(AccountSagaCommand command, String consumerGroup) {
        // Bỏ qua nếu eventId này đã từng được consumerGroup hiện tại xử lý thành công
        if (command.getEventId() != null &&
                processedEventRepository.existsByEventIdAndConsumerGroup(command.getEventId(), consumerGroup)) {
            log.warn("Duplicate AccountSagaCommand ignored. eventId={}, type={}, ref={}",
                    command.getEventId(), command.getCommandType(), command.getTransactionReference());
            return;
        }

        // Điều phối theo 3 lệnh chính của Transfer Saga: giữ tiền, quyết toán, hoàn tiền giữ
        TransferSagaReply reply = switch (command.getCommandType()) {
            case CMD_RESERVE_FUNDS -> reserveFunds(command);
            case CMD_SETTLE_TRANSFER -> settleTransfer(command);
            case CMD_RELEASE_FUNDS -> releaseFunds(command);
            default -> {
                log.warn("Unknown AccountSagaCommand type={}, ref={}",
                        command.getCommandType(), command.getTransactionReference());
                yield null;
            }
        };

        // Đánh dấu đã xử lý event trước khi gửi reply về Orchestrator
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

    // Bước 1 của Saga: tạm giữ tiền ở tài khoản nguồn (chưa trừ balance thật)
    private TransferSagaReply reserveFunds(AccountSagaCommand cmd) {
        // Idempotent theo transactionReference: nếu đã tạo hold trước đó thì trả kết quả tương ứng
        Optional<AccountHold> existingHoldOpt =
                accountHoldRepository.findByTransactionReference(cmd.getTransactionReference());
        if (existingHoldOpt.isPresent()) {
            AccountHold existing = existingHoldOpt.get();
            log.info("Idempotent RESERVE_FUNDS hit. ref={}, status={}",
                    cmd.getTransactionReference(), existing.getStatus());
            if (existing.getStatus() == AccountHoldStatus.RESERVED || existing.getStatus() == AccountHoldStatus.CAPTURED) {
                return buildReply(cmd, REPLY_FUNDS_RESERVED, true, null, existing.getId(), null, null);
            }
            return buildReply(cmd, REPLY_FUNDS_RESERVE_FAILED, false, "HOLD_ALREADY_RELEASED", existing.getId(), null, null);
        }

        if (cmd.getAmount() == null || cmd.getAmount().compareTo(BigDecimal.ZERO) <= 0) {
            return buildReply(cmd, REPLY_FUNDS_RESERVE_FAILED, false, "INVALID_AMOUNT", null, null, null);
        }

        // Khóa dòng tài khoản nguồn để tránh 2 giao dịch giữ quá số dư khả dụng cùng lúc
        Optional<Account> sourceOpt = accountRepository.findByAccountNumberForUpdate(cmd.getFromAccountNumber());
        if (sourceOpt.isEmpty()) {
            return buildReply(cmd, REPLY_FUNDS_RESERVE_FAILED, false, "SOURCE_ACCOUNT_NOT_FOUND", null, null, null);
        }

        Account source = sourceOpt.get();
        if (source.getAccountStatus() != AccountStatus.ACTIVE) {
            return buildReply(cmd, REPLY_FUNDS_RESERVE_FAILED, false, "SOURCE_ACCOUNT_NOT_ACTIVE", null, null, null);
        }

        if (cmd.getCurrency() != null && !source.getCurrency().name().equalsIgnoreCase(cmd.getCurrency())) {
            return buildReply(cmd, REPLY_FUNDS_RESERVE_FAILED, false, "CURRENCY_MISMATCH", null, null, null);
        }

        if (source.getAvailableBalance().compareTo(cmd.getAmount()) < 0) {
            return buildReply(cmd, REPLY_FUNDS_RESERVE_FAILED, false, "INSUFFICIENT_AVAILABLE_BALANCE", null, null, null);
        }

        BigDecimal currentReserved = source.getReservedBalance() != null ? source.getReservedBalance() : BigDecimal.ZERO;
        source.setReservedBalance(currentReserved.add(cmd.getAmount()));
        accountRepository.save(source);

        LocalDateTime now = LocalDateTime.now();
        AccountHold hold = accountHoldRepository.save(AccountHold.builder()
                .transactionReference(cmd.getTransactionReference())
                .accountNumber(source.getAccountNumber())
                .amount(cmd.getAmount())
                .status(AccountHoldStatus.RESERVED)
                .createdAt(now)
                .updatedAt(now)
                .build());

        log.info("Funds reserved. ref={}, account={}, amount={}, holdId={}",
                cmd.getTransactionReference(), source.getAccountNumber(), cmd.getAmount(), hold.getId());

        return buildReply(cmd, REPLY_FUNDS_RESERVED, true, null, hold.getId(), null, null);
    }

    // Bước 3 của Saga: quyết toán thật (trừ tiền nguồn + giải phóng hold + cộng tiền đích)
    private TransferSagaReply settleTransfer(AccountSagaCommand cmd) {
        Optional<AccountHold> holdOpt = accountHoldRepository.findByTransactionReference(cmd.getTransactionReference());
        if (holdOpt.isEmpty()) {
            return buildReply(cmd, REPLY_TRANSFER_SETTLE_FAILED, false, "HOLD_NOT_FOUND", null, null, null);
        }

        AccountHold hold = holdOpt.get();
        // Idempotent: nếu hold đã CAPTURED thì trả luôn snapshot hiện tại, không cộng/trừ lại
        if (hold.getStatus() == AccountHoldStatus.CAPTURED) {
            log.info("Idempotent SETTLE_TRANSFER hit. ref={}", cmd.getTransactionReference());
            Account source = accountRepository.findByAccountNumber(cmd.getFromAccountNumber()).orElse(null);
            Account dest = accountRepository.findByAccountNumber(cmd.getToAccountNumber()).orElse(null);
            return buildReply(cmd, REPLY_TRANSFER_SETTLED, true, null, hold.getId(),
                    source != null ? toSnapshot(source) : null,
                    dest != null ? toSnapshot(dest) : null);
        }

        if (hold.getStatus() != AccountHoldStatus.RESERVED) {
            return buildReply(cmd, REPLY_TRANSFER_SETTLE_FAILED, false, "HOLD_NOT_RESERVED", hold.getId(), null, null);
        }

        if (cmd.getFromAccountNumber().equals(cmd.getToAccountNumber())) {
            return buildReply(cmd, REPLY_TRANSFER_SETTLE_FAILED, false, "SAME_ACCOUNT_TRANSFER", hold.getId(), null, null);
        }

        // Luôn khóa 2 tài khoản theo thứ tự accountNumber tăng dần để tránh deadlock khi A->B và B->A chạy cùng lúc
        String firstNumber = cmd.getFromAccountNumber().compareTo(cmd.getToAccountNumber()) < 0
                ? cmd.getFromAccountNumber()
                : cmd.getToAccountNumber();
        String secondNumber = firstNumber.equals(cmd.getFromAccountNumber())
                ? cmd.getToAccountNumber()
                : cmd.getFromAccountNumber();

        Optional<Account> firstOpt = accountRepository.findByAccountNumberForUpdate(firstNumber);
        Optional<Account> secondOpt = accountRepository.findByAccountNumberForUpdate(secondNumber);

        if (firstOpt.isEmpty() || secondOpt.isEmpty()) {
            return buildReply(cmd, REPLY_TRANSFER_SETTLE_FAILED, false, "ACCOUNT_NOT_FOUND", hold.getId(), null, null);
        }

        Account source = firstOpt.get().getAccountNumber().equals(cmd.getFromAccountNumber())
                ? firstOpt.get()
                : secondOpt.get();
        Account destination = source == firstOpt.get() ? secondOpt.get() : firstOpt.get();

        if (source.getAccountStatus() != AccountStatus.ACTIVE) {
            return buildReply(cmd, REPLY_TRANSFER_SETTLE_FAILED, false, "SOURCE_ACCOUNT_NOT_ACTIVE", hold.getId(), null, null);
        }
        if (destination.getAccountStatus() != AccountStatus.ACTIVE) {
            return buildReply(cmd, REPLY_TRANSFER_SETTLE_FAILED, false, "DESTINATION_ACCOUNT_NOT_ACTIVE", hold.getId(), null, null);
        }
        if (source.getCurrency() != destination.getCurrency()) {
            return buildReply(cmd, REPLY_TRANSFER_SETTLE_FAILED, false, "CURRENCY_MISMATCH", hold.getId(), null, null);
        }

        BigDecimal reserved = source.getReservedBalance() != null ? source.getReservedBalance() : BigDecimal.ZERO;
        BigDecimal newReserved = reserved.subtract(hold.getAmount());
        if (newReserved.compareTo(BigDecimal.ZERO) < 0) {
            newReserved = BigDecimal.ZERO;
        }

        if (source.getBalance().compareTo(hold.getAmount()) < 0) {
            return buildReply(cmd, REPLY_TRANSFER_SETTLE_FAILED, false, "INSUFFICIENT_BALANCE_AT_SETTLE", hold.getId(), null, null);
        }

        source.setBalance(source.getBalance().subtract(hold.getAmount()));
        source.setReservedBalance(newReserved);
        destination.setBalance(destination.getBalance().add(hold.getAmount()));

        accountRepository.saveAll(List.of(source, destination));

        hold.setStatus(AccountHoldStatus.CAPTURED);
        hold.setUpdatedAt(LocalDateTime.now());
        accountHoldRepository.save(hold);

        log.info("Transfer settled. ref={}, from={}, to={}, amount={}",
                cmd.getTransactionReference(), source.getAccountNumber(), destination.getAccountNumber(), hold.getAmount());

        return buildReply(cmd, REPLY_TRANSFER_SETTLED, true, null, hold.getId(),
                toSnapshot(source), toSnapshot(destination));
    }

    // Bước bù trừ (Compensation): hoàn lại tiền tạm giữ khi fraud check từ chối hoặc settle thất bại
    private TransferSagaReply releaseFunds(AccountSagaCommand cmd) {
        Optional<AccountHold> holdOpt = accountHoldRepository.findByTransactionReference(cmd.getTransactionReference());
        // Không có hold hoặc đã RELEASED rồi thì vẫn báo thành công để Saga kết thúc sạch (idempotent)
        if (holdOpt.isEmpty()) {
            log.info("Idempotent RELEASE_FUNDS: no hold found for ref={}", cmd.getTransactionReference());
            return buildReply(cmd, REPLY_FUNDS_RELEASED, true, null, null, null, null);
        }

        AccountHold hold = holdOpt.get();
        if (hold.getStatus() == AccountHoldStatus.RELEASED) {
            log.info("Idempotent RELEASE_FUNDS: hold already released for ref={}", cmd.getTransactionReference());
            return buildReply(cmd, REPLY_FUNDS_RELEASED, true, null, hold.getId(), null, null);
        }

        if (hold.getStatus() == AccountHoldStatus.CAPTURED) {
            log.warn("RELEASE_FUNDS called on already CAPTURED hold. ref={}", cmd.getTransactionReference());
            return buildReply(cmd, REPLY_FUNDS_RELEASED, false, "HOLD_ALREADY_CAPTURED", hold.getId(), null, null);
        }

        Account source = accountRepository.findByAccountNumberForUpdate(hold.getAccountNumber()).orElse(null);
        if (source != null) {
            BigDecimal reserved = source.getReservedBalance() != null ? source.getReservedBalance() : BigDecimal.ZERO;
            BigDecimal updatedReserved = reserved.subtract(hold.getAmount());
            if (updatedReserved.compareTo(BigDecimal.ZERO) < 0) {
                updatedReserved = BigDecimal.ZERO;
            }
            source.setReservedBalance(updatedReserved);
            accountRepository.save(source);
        }

        hold.setStatus(AccountHoldStatus.RELEASED);
        hold.setUpdatedAt(LocalDateTime.now());
        accountHoldRepository.save(hold);

        log.info("Funds released. ref={}, account={}, amount={}",
                cmd.getTransactionReference(), hold.getAccountNumber(), hold.getAmount());

        return buildReply(cmd, REPLY_FUNDS_RELEASED, true, null, hold.getId(), null, null);
    }

    private TransferSagaReply buildReply(
            AccountSagaCommand cmd,
            String replyType,
            boolean success,
            String reason,
            UUID holdId,
            AccountBalanceSnapshot debitAccount,
            AccountBalanceSnapshot creditAccount) {

        return TransferSagaReply.builder()
                .eventId(UUID.randomUUID())
                .sagaId(cmd.getSagaId())
                .transactionReference(cmd.getTransactionReference())
                .replyType(replyType)
                .success(success)
                .reason(reason)
                .holdId(holdId)
                .debitAccount(debitAccount)
                .creditAccount(creditAccount)
                .correlationId(cmd.getCorrelationId())
                .occurredAt(Instant.now())
                .build();
    }

    private AccountBalanceSnapshot toSnapshot(Account account) {
        return AccountBalanceSnapshot.builder()
                .accountNumber(account.getAccountNumber())
                .email(account.getUser() != null ? account.getUser().getEmail() : null)
                .firstName(account.getUser() != null ? account.getUser().getFirstName() : null)
                .currentBalance(account.getBalance())
                .build();
    }
}
