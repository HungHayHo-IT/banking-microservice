package com.transaction_service.saga;

import com.transaction_service.config.KafkaTopicProperties;
import com.transaction_service.cqrs.query.ProcessedEvent;
import com.transaction_service.cqrs.query.ProcessedEventRepository;
import com.transaction_service.dto.AccountBalanceSnapshot;
import com.transaction_service.dto.AccountDTO;
import com.transaction_service.dto.ApiResponse;
import com.transaction_service.dto.TransferRequest;
import com.transaction_service.entity.Transaction;
import com.transaction_service.enums.AccountStatus;
import com.transaction_service.enums.Channel;
import com.transaction_service.enums.Currency;
import com.transaction_service.enums.TransactionStatus;
import com.transaction_service.enums.TransactionType;
import com.transaction_service.exception.BadRequestException;
import com.transaction_service.exception.ForbiddenException;
import com.transaction_service.exception.NotFoundException;
import com.transaction_service.exception.ServiceUnavailableException;
import com.transaction_service.feign.AccountFeignClient;
import com.transaction_service.idempotency.IdempotencyRecord;
import com.transaction_service.idempotency.IdempotencyService;
import com.transaction_service.kafka.dto.TransactionCompletedEvent;
import com.transaction_service.kafka.dto.TransactionFailedEvent;
import com.transaction_service.kafka.outbox.OutboxEventService;
import com.transaction_service.ledger.LedgerService;
import com.transaction_service.repository.TransactionRepository;
import feign.FeignException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Service
@RequiredArgsConstructor
@Slf4j
public class TransferSagaOrchestrator {

    private static final String TRANSFER_ENDPOINT = "POST /api/transactions/transfer";
    private static final long SAGA_TIMEOUT_SECONDS = 120L;
    private static final String BANK_CODE = "BANK NOW";
    private static final List<TransferSagaState> ACTIVE_STATES = List.of(
            TransferSagaState.INITIATED,
            TransferSagaState.RESERVING_FUNDS,
            TransferSagaState.CHECKING_FRAUD,
            TransferSagaState.SETTLING_TRANSFER,
            TransferSagaState.COMPENSATING_FUNDS,
            TransferSagaState.COMPENSATING_ALL
    );

    private final TransferSagaRepository transferSagaRepository;
    private final TransactionRepository transactionRepository;
    private final ProcessedEventRepository processedEventRepository;
    private final OutboxEventService outboxEventService;
    private final IdempotencyService idempotencyService;
    private final LedgerService ledgerService;
    private final AccountFeignClient accountFeignClient;
    private final KafkaTopicProperties topics;

    @Transactional
    public TransferSagaResponse startTransferSaga(
            TransferRequest request,
            String correlationId,
            String idempotencyKey
    ) {
        if (request.getFromAccountNumber().equals(request.getToAccountNumber())) {
            throw new BadRequestException("Source and destination accounts must be different");
        }

        Authentication authentication = getAuthenticatedUser();
        String ownerEmail = authentication.getName();

        String requestHash = idempotencyService.computeRequestHash(request);
        Optional<IdempotencyRecord> existingOpt =
                idempotencyService.findExisting(idempotencyKey, TRANSFER_ENDPOINT, ownerEmail, requestHash);
        if (existingOpt.isPresent()) {
            log.info("Idempotent transfer replay hit. key={}, owner={}", idempotencyKey, ownerEmail);
            return idempotencyService.deserializeResponse(existingOpt.get(), TransferSagaResponse.class);
        }

        String resolvedCorrelationId = (correlationId == null || correlationId.isBlank())
                ? UUID.randomUUID().toString()
                : correlationId;

        AccountDTO sourceAccount = fetchOwnedSourceAccount(
                request.getFromAccountNumber(), ownerEmail, resolvedCorrelationId
        );

        String reference = "TRF-" + UUID.randomUUID();
        LocalDateTime now = LocalDateTime.now();
        Currency currency = sourceAccount.getCurrency() != null ? sourceAccount.getCurrency() : Currency.VND;

        Transaction transaction = transactionRepository.save(Transaction.builder()
                .reference(reference)
                .fromAccountNumber(request.getFromAccountNumber())
                .fromBankCode(BANK_CODE)
                .toAccountNumber(request.getToAccountNumber())
                .toBankCode(BANK_CODE)
                .amount(request.getAmount())
                .description(request.getDescription())
                .currency(currency)
                .transactionType(TransactionType.TRANSFER)
                .transactionStatus(TransactionStatus.PENDING)
                .channel(Channel.API)
                .createdAt(now)
                .updatedAt(now)
                .build());

        TransferSaga saga = transferSagaRepository.save(TransferSaga.builder()
                .transactionReference(reference)
                .fromAccountNumber(request.getFromAccountNumber())
                .toAccountNumber(request.getToAccountNumber())
                .amount(request.getAmount())
                .currency(currency.name())
                .description(request.getDescription())
                .initiatedBy(ownerEmail)
                .correlationId(resolvedCorrelationId)
                .state(TransferSagaState.RESERVING_FUNDS)
                .fundsReserved(false)
                .limitReserved(false)
                .createdAt(now)
                .updatedAt(now)
                .expiresAt(now.plusSeconds(SAGA_TIMEOUT_SECONDS))
                .build());

        outboxEventService.saveEvent(
                topics.getSagaAccountCommand(),
                reference,
                AccountSagaCommand.CMD_RESERVE_FUNDS,
                buildAccountCommand(saga, AccountSagaCommand.CMD_RESERVE_FUNDS)
        );

        TransferSagaResponse response = toResponse(saga, transaction.getTransactionStatus());

        idempotencyService.saveRecord(
                idempotencyKey,
                TRANSFER_ENDPOINT,
                ownerEmail,
                requestHash,
                reference,
                HttpStatus.ACCEPTED.value(),
                response
        );

        log.info("Transfer saga started. sagaId={}, ref={}, correlationId={}",
                saga.getId(), reference, resolvedCorrelationId);
        return response;
    }

    @Transactional
    public void handleReply(TransferSagaReply reply, String consumerGroup) {
        if (reply == null
                || reply.getTransactionReference() == null || reply.getTransactionReference().isBlank()
                || reply.getReplyType() == null || reply.getReplyType().isBlank()) {
            throw new IllegalArgumentException("Invalid TransferSagaReply payload: missing required fields");
        }

        if (reply.getEventId() != null
                && processedEventRepository.existsByEventIdAndConsumerGroup(reply.getEventId(), consumerGroup)) {
            log.warn("Duplicate TransferSagaReply ignored. eventId={}, replyType={}, ref={}",
                    reply.getEventId(), reply.getReplyType(), reply.getTransactionReference());
            return;
        }

        Optional<TransferSaga> sagaOpt =
                transferSagaRepository.findByTransactionReference(reply.getTransactionReference());
        if (sagaOpt.isEmpty()) {
            log.warn("TransferSaga not found for reply. ref={}, replyType={}",
                    reply.getTransactionReference(), reply.getReplyType());
            return;
        }

        TransferSaga saga = sagaOpt.get();
        if (saga.getState().isTerminal()) {
            log.info("Ignoring reply for terminal saga. ref={}, state={}, replyType={}",
                    saga.getTransactionReference(), saga.getState(), reply.getReplyType());
            saveProcessedEvent(reply.getEventId(), consumerGroup);
            return;
        }

        Transaction transaction = transactionRepository.findByReference(saga.getTransactionReference()).orElse(null);
        LocalDateTime now = LocalDateTime.now();

        switch (reply.getReplyType()) {
            case TransferSagaReply.REPLY_FUNDS_RESERVED -> onFundsReserved(saga, transaction, reply, now);
            case TransferSagaReply.REPLY_FUNDS_RESERVE_FAILED -> onFundsReserveFailed(saga, transaction, reply, now);
            case TransferSagaReply.REPLY_FRAUD_APPROVED -> onFraudApproved(saga, now);
            case TransferSagaReply.REPLY_FRAUD_REJECTED -> onFraudRejected(saga, reply, now);
            case TransferSagaReply.REPLY_TRANSFER_SETTLED -> onTransferSettled(saga, transaction, reply, now);
            case TransferSagaReply.REPLY_TRANSFER_SETTLE_FAILED -> onTransferSettleFailed(saga, reply, now);
            case TransferSagaReply.REPLY_FUNDS_RELEASED -> onFundsReleased(saga, transaction, now);
            case TransferSagaReply.REPLY_LIMIT_COMPENSATED -> onLimitCompensated(saga, transaction, now);
            default -> log.warn("Unknown TransferSagaReply type={}, ref={}",
                    reply.getReplyType(), reply.getTransactionReference());
        }

        saga.setUpdatedAt(now);
        transferSagaRepository.save(saga);

        if (transaction != null) {
            transaction.setUpdatedAt(now);
            transactionRepository.save(transaction);
        }

        saveProcessedEvent(reply.getEventId(), consumerGroup);
    }

    @Transactional
    public void recoverTimedOutSagas() {
        LocalDateTime now = LocalDateTime.now();
        List<TransferSaga> timedOut = transferSagaRepository.findByStateInAndExpiresAtBefore(ACTIVE_STATES, now);

        for (TransferSaga saga : timedOut) {
            Transaction transaction = transactionRepository.findByReference(saga.getTransactionReference()).orElse(null);
            if (saga.getFailureReason() == null || saga.getFailureReason().isBlank()) {
                saga.setFailureReason("SAGA_TIMEOUT");
            }

            if (saga.getState() == TransferSagaState.CHECKING_FRAUD) {
                saga.setState(TransferSagaState.COMPENSATING_FUNDS);
                saga.setExpiresAt(now.plusSeconds(SAGA_TIMEOUT_SECONDS));
                outboxEventService.saveEvent(
                        topics.getSagaAccountCommand(),
                        saga.getTransactionReference(),
                        AccountSagaCommand.CMD_RELEASE_FUNDS,
                        buildAccountCommand(saga, AccountSagaCommand.CMD_RELEASE_FUNDS)
                );
                log.warn("Saga timeout during CHECKING_FRAUD; compensating funds. ref={}", saga.getTransactionReference());
            } else if (saga.getState() == TransferSagaState.SETTLING_TRANSFER) {
                saga.setState(TransferSagaState.COMPENSATING_ALL);
                saga.setExpiresAt(now.plusSeconds(SAGA_TIMEOUT_SECONDS));
                outboxEventService.saveEvent(
                        topics.getSagaAccountCommand(),
                        saga.getTransactionReference(),
                        AccountSagaCommand.CMD_RELEASE_FUNDS,
                        buildAccountCommand(saga, AccountSagaCommand.CMD_RELEASE_FUNDS)
                );
                outboxEventService.saveEvent(
                        topics.getSagaFraudCommand(),
                        saga.getTransactionReference(),
                        FraudSagaCommand.CMD_COMPENSATE_DAILY_LIMIT,
                        buildFraudCommand(saga, FraudSagaCommand.CMD_COMPENSATE_DAILY_LIMIT, saga.getFailureReason())
                );
                log.warn("Saga timeout during SETTLING_TRANSFER; compensating all. ref={}", saga.getTransactionReference());
            } else {
                TransferSagaState previousState = saga.getState();
                saga.setState(TransferSagaState.FAILED);
                if (transaction != null) {
                    transaction.setTransactionStatus(TransactionStatus.FAILED);
                    transaction.setFailureReason(saga.getFailureReason());
                    transaction.setUpdatedAt(now);
                    transactionRepository.save(transaction);
                }
                outboxEventService.saveEvent(
                        topics.getTransactionFailed(),
                        saga.getTransactionReference(),
                        "banking.transaction.failed",
                        buildTransactionFailedEvent(saga, TransactionStatus.FAILED)
                );
                log.warn("Saga timed out and marked FAILED. ref={}, previousState={}",
                        saga.getTransactionReference(), previousState);
            }

            saga.setUpdatedAt(now);
            transferSagaRepository.save(saga);
        }
    }

    @Transactional(readOnly = true)
    public TransferSagaResponse getSagaStatus(String reference) {
        TransferSaga saga = transferSagaRepository.findByTransactionReference(reference)
                .orElseThrow(() -> new NotFoundException("Transfer saga not found: " + reference));

        Authentication authentication = getAuthenticatedUser();
        boolean isAdmin = authentication.getAuthorities().stream()
                .anyMatch(a -> "ADMIN".equals(a.getAuthority()) || "ROLE_ADMIN".equals(a.getAuthority()));
        if (!isAdmin && !saga.getInitiatedBy().equalsIgnoreCase(authentication.getName())) {
            throw new ForbiddenException("You are not allowed to view saga " + reference);
        }

        TransactionStatus txStatus = transactionRepository.findByReference(reference)
                .map(Transaction::getTransactionStatus)
                .orElse(null);
        return toResponse(saga, txStatus);
    }

    private void onFundsReserved(TransferSaga saga, Transaction transaction, TransferSagaReply reply, LocalDateTime now) {
        if (saga.getState() != TransferSagaState.RESERVING_FUNDS) {
            return;
        }
        saga.setFundsReserved(true);
        saga.setHoldId(reply.getHoldId());
        saga.setState(TransferSagaState.CHECKING_FRAUD);
        saga.setExpiresAt(now.plusSeconds(SAGA_TIMEOUT_SECONDS));
        if (transaction != null) {
            transaction.setTransactionStatus(TransactionStatus.PROCESSING);
        }
        outboxEventService.saveEvent(
                topics.getSagaFraudCommand(),
                saga.getTransactionReference(),
                FraudSagaCommand.CMD_VALIDATE_FRAUD_LIMIT,
                buildFraudCommand(saga, FraudSagaCommand.CMD_VALIDATE_FRAUD_LIMIT, null)
        );
    }

    private void onFundsReserveFailed(TransferSaga saga, Transaction transaction, TransferSagaReply reply, LocalDateTime now) {
        if (saga.getState() != TransferSagaState.RESERVING_FUNDS) {
            return;
        }
        saga.setFundsReserved(false);
        saga.setFailureReason(reply.getReason());
        saga.setState(TransferSagaState.FAILED);
        if (transaction != null) {
            transaction.setTransactionStatus(TransactionStatus.FAILED);
            transaction.setFailureReason(reply.getReason());
        }
        outboxEventService.saveEvent(
                topics.getTransactionFailed(),
                saga.getTransactionReference(),
                "banking.transaction.failed",
                buildTransactionFailedEvent(saga, TransactionStatus.FAILED)
        );
    }

    private void onFraudApproved(TransferSaga saga, LocalDateTime now) {
        if (saga.getState() != TransferSagaState.CHECKING_FRAUD) {
            return;
        }
        saga.setLimitReserved(true);
        saga.setState(TransferSagaState.SETTLING_TRANSFER);
        saga.setExpiresAt(now.plusSeconds(SAGA_TIMEOUT_SECONDS));
        outboxEventService.saveEvent(
                topics.getSagaAccountCommand(),
                saga.getTransactionReference(),
                AccountSagaCommand.CMD_SETTLE_TRANSFER,
                buildAccountCommand(saga, AccountSagaCommand.CMD_SETTLE_TRANSFER)
        );
    }

    private void onFraudRejected(TransferSaga saga, TransferSagaReply reply, LocalDateTime now) {
        if (saga.getState() != TransferSagaState.CHECKING_FRAUD) {
            return;
        }
        saga.setLimitReserved(false);
        saga.setFailureReason(reply.getReason());
        saga.setState(TransferSagaState.COMPENSATING_FUNDS);
        saga.setExpiresAt(now.plusSeconds(SAGA_TIMEOUT_SECONDS));
        outboxEventService.saveEvent(
                topics.getSagaAccountCommand(),
                saga.getTransactionReference(),
                AccountSagaCommand.CMD_RELEASE_FUNDS,
                buildAccountCommand(saga, AccountSagaCommand.CMD_RELEASE_FUNDS)
        );
    }

    private void onTransferSettled(TransferSaga saga, Transaction transaction, TransferSagaReply reply, LocalDateTime now) {
        if (saga.getState() != TransferSagaState.SETTLING_TRANSFER) {
            return;
        }
        AccountBalanceSnapshot debit = reply.getDebitAccount();
        AccountBalanceSnapshot credit = reply.getCreditAccount();

        ledgerService.recordTransferEntries(
                saga.getTransactionReference(),
                saga.getFromAccountNumber(),
                debit != null ? debit.getCurrentBalance() : null,
                saga.getToAccountNumber(),
                credit != null ? credit.getCurrentBalance() : null,
                saga.getAmount(),
                saga.getCurrency()
        );

        saga.setFundsReserved(false);
        saga.setState(TransferSagaState.COMPLETED);
        if (transaction != null) {
            transaction.setTransactionStatus(TransactionStatus.SUCCESS);
        }

        TransactionCompletedEvent completedEvent = TransactionCompletedEvent.builder()
                .eventId(UUID.randomUUID())
                .eventType("banking.transaction.completed")
                .eventVersion(1)
                .occurredAt(Instant.now())
                .correlationId(saga.getCorrelationId())
                .aggregateId(saga.getTransactionReference())
                .transactionReference(saga.getTransactionReference())
                .transactionType(TransactionType.TRANSFER.name())
                .fromAccountNumber(debit != null && debit.getAccountNumber() != null ? debit.getAccountNumber() : saga.getFromAccountNumber())
                .fromEmail(debit != null ? debit.getEmail() : null)
                .fromFirstName(debit != null ? debit.getFirstName() : null)
                .fromCurrentBalance(debit != null ? debit.getCurrentBalance() : null)
                .toAccountNumber(credit != null && credit.getAccountNumber() != null ? credit.getAccountNumber() : saga.getToAccountNumber())
                .toEmail(credit != null ? credit.getEmail() : null)
                .toFirstName(credit != null ? credit.getFirstName() : null)
                .toCurrentBalance(credit != null ? credit.getCurrentBalance() : null)
                .amount(saga.getAmount())
                .currency(saga.getCurrency())
                .status(TransactionStatus.SUCCESS.name())
                .description(saga.getDescription())
                .build();

        outboxEventService.saveEvent(
                topics.getTransactionCompleted(),
                saga.getTransactionReference(),
                "banking.transaction.completed",
                completedEvent
        );
    }

    private void onTransferSettleFailed(TransferSaga saga, TransferSagaReply reply, LocalDateTime now) {
        if (saga.getState() != TransferSagaState.SETTLING_TRANSFER) {
            return;
        }
        saga.setFailureReason(reply.getReason());
        saga.setState(TransferSagaState.COMPENSATING_ALL);
        saga.setExpiresAt(now.plusSeconds(SAGA_TIMEOUT_SECONDS));

        outboxEventService.saveEvent(
                topics.getSagaAccountCommand(),
                saga.getTransactionReference(),
                AccountSagaCommand.CMD_RELEASE_FUNDS,
                buildAccountCommand(saga, AccountSagaCommand.CMD_RELEASE_FUNDS)
        );
        outboxEventService.saveEvent(
                topics.getSagaFraudCommand(),
                saga.getTransactionReference(),
                FraudSagaCommand.CMD_COMPENSATE_DAILY_LIMIT,
                buildFraudCommand(saga, FraudSagaCommand.CMD_COMPENSATE_DAILY_LIMIT, reply.getReason())
        );
    }

    private void onFundsReleased(TransferSaga saga, Transaction transaction, LocalDateTime now) {
        if (saga.getState() != TransferSagaState.COMPENSATING_FUNDS
                && saga.getState() != TransferSagaState.COMPENSATING_ALL) {
            return;
        }
        saga.setFundsReserved(false);
        finalizeCompensationIfComplete(saga, transaction);
    }

    private void onLimitCompensated(TransferSaga saga, Transaction transaction, LocalDateTime now) {
        if (saga.getState() != TransferSagaState.COMPENSATING_ALL
                && saga.getState() != TransferSagaState.COMPENSATING_FUNDS) {
            return;
        }
        saga.setLimitReserved(false);
        finalizeCompensationIfComplete(saga, transaction);
    }

    private void finalizeCompensationIfComplete(TransferSaga saga, Transaction transaction) {
        if (saga.isFundsReserved() || saga.isLimitReserved()) {
            return;
        }
        saga.setState(TransferSagaState.COMPENSATED);
        if (transaction != null) {
            transaction.setTransactionStatus(TransactionStatus.COMPENSATED);
            transaction.setFailureReason(saga.getFailureReason());
        }
        outboxEventService.saveEvent(
                topics.getTransactionFailed(),
                saga.getTransactionReference(),
                "banking.transaction.failed",
                buildTransactionFailedEvent(saga, TransactionStatus.COMPENSATED)
        );
    }

    private void saveProcessedEvent(UUID eventId, String consumerGroup) {
        if (eventId == null) {
            return;
        }
        processedEventRepository.save(ProcessedEvent.builder()
                .eventId(eventId)
                .consumerGroup(consumerGroup)
                .processedAt(LocalDateTime.now())
                .build());
    }

    private AccountDTO fetchOwnedSourceAccount(String accountNumber, String ownerEmail, String correlationId) {
        ApiResponse<AccountDTO> response;
        try {
            response = accountFeignClient.getAccountByNumber(accountNumber, correlationId);
        } catch (FeignException.NotFound ex) {
            throw new NotFoundException("Account " + accountNumber + " not found");
        } catch (FeignException.Forbidden ex) {
            throw new ForbiddenException("You are not allowed to transfer from account " + accountNumber);
        } catch (FeignException ex) {
            log.error("Failed to fetch source account. accountNumber={}, status={}", accountNumber, ex.status(), ex);
            throw new ServiceUnavailableException("User Account Service is unavailable");
        }

        if (response == null || response.data() == null) {
            throw new NotFoundException("Account " + accountNumber + " not found");
        }

        AccountDTO account = response.data();
        if (account.getOwnerEmail() == null || !account.getOwnerEmail().equalsIgnoreCase(ownerEmail)) {
            throw new ForbiddenException("You are not the owner of account " + accountNumber);
        }
        if (account.getAccountStatus() == AccountStatus.CLOSED) {
            throw new BadRequestException("Transaction Denied: Account is Closed");
        }
        return account;
    }

    private Authentication getAuthenticatedUser() {
        Authentication authentication = SecurityContextHolder.getContext().getAuthentication();
        if (authentication == null || !authentication.isAuthenticated()) {
            throw new ForbiddenException("Authentication is required");
        }
        return authentication;
    }

    private AccountSagaCommand buildAccountCommand(TransferSaga saga, String commandType) {
        return AccountSagaCommand.builder()
                .eventId(UUID.randomUUID())
                .commandType(commandType)
                .sagaId(saga.getId())
                .transactionReference(saga.getTransactionReference())
                .fromAccountNumber(saga.getFromAccountNumber())
                .toAccountNumber(saga.getToAccountNumber())
                .amount(saga.getAmount())
                .currency(saga.getCurrency())
                .correlationId(saga.getCorrelationId())
                .occurredAt(Instant.now())
                .build();
    }

    private FraudSagaCommand buildFraudCommand(TransferSaga saga, String commandType, String reason) {
        return FraudSagaCommand.builder()
                .eventId(UUID.randomUUID())
                .commandType(commandType)
                .sagaId(saga.getId())
                .transactionReference(saga.getTransactionReference())
                .fromAccountNumber(saga.getFromAccountNumber())
                .toAccountNumber(saga.getToAccountNumber())
                .amount(saga.getAmount())
                .currency(saga.getCurrency())
                .reason(reason)
                .correlationId(saga.getCorrelationId())
                .occurredAt(Instant.now())
                .build();
    }

    private TransactionFailedEvent buildTransactionFailedEvent(TransferSaga saga, TransactionStatus status) {
        return TransactionFailedEvent.builder()
                .eventId(UUID.randomUUID())
                .eventType("banking.transaction.failed")
                .eventVersion(1)
                .occurredAt(Instant.now())
                .correlationId(saga.getCorrelationId())
                .aggregateId(saga.getTransactionReference())
                .transactionReference(saga.getTransactionReference())
                .transactionType(TransactionType.TRANSFER.name())
                .fromAccountNumber(saga.getFromAccountNumber())
                .toAccountNumber(saga.getToAccountNumber())
                .amount(saga.getAmount())
                .currency(saga.getCurrency())
                .status(status.name())
                .failureReason(saga.getFailureReason())
                .build();
    }

    private TransferSagaResponse toResponse(TransferSaga saga, TransactionStatus status) {
        return TransferSagaResponse.builder()
                .sagaId(saga.getId())
                .reference(saga.getTransactionReference())
                .fromAccountNumber(saga.getFromAccountNumber())
                .toAccountNumber(saga.getToAccountNumber())
                .amount(saga.getAmount())
                .currency(saga.getCurrency())
                .status(status)
                .sagaState(saga.getState())
                .failureReason(saga.getFailureReason())
                .createdAt(saga.getCreatedAt())
                .updatedAt(saga.getUpdatedAt())
                .build();
    }
}
