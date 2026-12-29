package com.transaction_service.service.impl;

import com.transaction_service.config.KafkaTopicProperties;
import com.transaction_service.dto.AccountBalanceSnapshot;
import com.transaction_service.dto.ApiResponse;
import com.transaction_service.dto.DepositRequest;
import com.transaction_service.dto.InternalBalanceOperationRequest;
import com.transaction_service.dto.TransactionDTO;
import com.transaction_service.dto.WithdrawRequest;
import com.transaction_service.entity.Transaction;
import com.transaction_service.enums.Channel;
import com.transaction_service.enums.Currency;
import com.transaction_service.enums.TransactionDirection;
import com.transaction_service.enums.TransactionStatus;
import com.transaction_service.enums.TransactionType;
import com.transaction_service.exception.BadRequestException;
import com.transaction_service.exception.ForbiddenException;
import com.transaction_service.exception.NotFoundException;
import com.transaction_service.exception.ServiceUnavailableException;
import com.transaction_service.feign.AccountFeignClient;
import com.transaction_service.kafka.dto.TransactionCompletedEvent;
import com.transaction_service.kafka.outbox.OutboxEventService;
import com.transaction_service.ledger.LedgerService;
import com.transaction_service.repository.TransactionRepository;
import com.transaction_service.service.TransactionService;
import feign.FeignException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.modelmapper.ModelMapper;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;

@Service
@RequiredArgsConstructor
@Slf4j
public class TransactionServiceImpl implements TransactionService {

    private final TransactionRepository transactionRepository;
    private final AccountFeignClient accountFeignClient;
    private final ModelMapper modelMapper;
    private final OutboxEventService outboxEventService;
    private final LedgerService ledgerService;
    private final KafkaTopicProperties topics;

    @Transactional
    @Override
    public ApiResponse<TransactionDTO> deposit(DepositRequest request, String correlationId) {
        String reference = generateReference("DEP");

        InternalBalanceOperationRequest internalRequest = InternalBalanceOperationRequest.builder()
                .reference(reference)
                .accountNumber(request.getToAccountNumber())
                .amount(request.getAmount())
                .description(request.getDescription())
                .build();

        AccountBalanceSnapshot snapshot = callAccountOperation(
                () -> accountFeignClient.deposit(internalRequest, correlationId),
                "Deposit"
        );

        LocalDateTime now = LocalDateTime.now();
        Transaction deposit = Transaction.builder()
                .reference(reference)
                .fromAccountNumber(LedgerService.VAULT_ACCOUNT)
                .fromBankCode("BANK NOW")
                .currency(Currency.VND)
                .toAccountNumber(request.getToAccountNumber())
                .toBankCode("BANK NOW")
                .amount(request.getAmount())
                .transactionDirection(TransactionDirection.CREDIT)
                .channel(Channel.API)
                .description(request.getDescription())
                .transactionType(TransactionType.DEPOSIT)
                .transactionStatus(TransactionStatus.SUCCESS)
                .createdAt(now)
                .updatedAt(now)
                .build();

        Transaction savedTransaction = transactionRepository.save(deposit);

        ledgerService.recordDepositEntries(
                reference,
                request.getToAccountNumber(),
                snapshot.getCurrentBalance(),
                request.getAmount(),
                Currency.VND.name()
        );

        TransactionCompletedEvent event = TransactionCompletedEvent.builder()
                .eventId(UUID.randomUUID())
                .eventType("banking.transaction.completed")
                .eventVersion(1)
                .occurredAt(Instant.now())
                .correlationId(correlationId)
                .aggregateId(reference)
                .transactionReference(reference)
                .transactionType(TransactionType.DEPOSIT.name())
                .fromAccountNumber(LedgerService.VAULT_ACCOUNT)
                .toAccountNumber(request.getToAccountNumber())
                .toEmail(snapshot.getEmail())
                .toFirstName(snapshot.getFirstName())
                .toCurrentBalance(snapshot.getCurrentBalance())
                .amount(request.getAmount())
                .currency(Currency.VND.name())
                .status(TransactionStatus.SUCCESS.name())
                .description(request.getDescription())
                .build();

        outboxEventService.saveEvent(
                topics.getTransactionCompleted(),
                reference,
                "banking.transaction.completed",
                event
        );

        return new ApiResponse<>(
                201,
                "Deposit Successful",
                modelMapper.map(savedTransaction, TransactionDTO.class)
        );
    }

    @Transactional
    @Override
    public ApiResponse<TransactionDTO> withdraw(WithdrawRequest request, String correlationId) {
        String reference = generateReference("WDR");

        InternalBalanceOperationRequest internalRequest = InternalBalanceOperationRequest.builder()
                .reference(reference)
                .accountNumber(request.getFromAccountNumber())
                .amount(request.getAmount())
                .description(request.getDescription())
                .build();

        AccountBalanceSnapshot snapshot = callAccountOperation(
                () -> accountFeignClient.withdraw(internalRequest, correlationId),
                "Withdrawal"
        );

        LocalDateTime now = LocalDateTime.now();
        Transaction withdrawalTxn = Transaction.builder()
                .reference(reference)
                .fromAccountNumber(request.getFromAccountNumber())
                .fromBankCode("BANK NOW")
                .currency(Currency.VND)
                .toAccountNumber(LedgerService.VAULT_ACCOUNT)
                .toBankCode("BANK NOW")
                .amount(request.getAmount())
                .channel(Channel.API)
                .description(request.getDescription())
                .transactionType(TransactionType.WITHDRAWAL)
                .transactionStatus(TransactionStatus.SUCCESS)
                .transactionDirection(TransactionDirection.DEBIT)
                .createdAt(now)
                .updatedAt(now)
                .build();

        Transaction savedWithdrawalTxn = transactionRepository.save(withdrawalTxn);

        ledgerService.recordWithdrawalEntries(
                reference,
                request.getFromAccountNumber(),
                snapshot.getCurrentBalance(),
                request.getAmount(),
                Currency.VND.name()
        );

        TransactionCompletedEvent event = TransactionCompletedEvent.builder()
                .eventId(UUID.randomUUID())
                .eventType("banking.transaction.completed")
                .eventVersion(1)
                .occurredAt(Instant.now())
                .correlationId(correlationId)
                .aggregateId(reference)
                .transactionReference(reference)
                .transactionType(TransactionType.WITHDRAWAL.name())
                .fromAccountNumber(request.getFromAccountNumber())
                .fromEmail(snapshot.getEmail())
                .fromFirstName(snapshot.getFirstName())
                .fromCurrentBalance(snapshot.getCurrentBalance())
                .toAccountNumber(LedgerService.VAULT_ACCOUNT)
                .amount(request.getAmount())
                .currency(Currency.VND.name())
                .status(TransactionStatus.SUCCESS.name())
                .description(request.getDescription())
                .build();

        outboxEventService.saveEvent(
                topics.getTransactionCompleted(),
                reference,
                "banking.transaction.completed",
                event
        );

        return new ApiResponse<>(
                201,
                "Withdrawal Successful",
                modelMapper.map(savedWithdrawalTxn, TransactionDTO.class)
        );
    }

    @Override
    public ApiResponse<TransactionDTO> getTransactionByReference(String reference) {
        log.info("reference is: {}", reference);

        Transaction txn = transactionRepository.findByReference(reference)
                .orElseThrow(() -> new NotFoundException("Transaction Not Found"));

        TransactionDTO dto = modelMapper.map(txn, TransactionDTO.class);

        return new ApiResponse<>(
                200,
                "Transaction Retrieved",
                dto
        );
    }

    @Override
    public ApiResponse<List<TransactionDTO>> getAllTransactionHistoryOfAnAccountNumber(String accountNumber) {
        List<Transaction> transactionList = transactionRepository.findAllByAccountNumber(accountNumber);

        log.info("transaction history count is {}", (long) transactionList.size());

        List<TransactionDTO> transactionDTOS = transactionList.stream()
                .map(t -> modelMapper.map(t, TransactionDTO.class))
                .toList();

        return new ApiResponse<>(
                200,
                "Transaction History Retrieved for the Account",
                transactionDTOS
        );
    }

    @Override
    public ApiResponse<List<TransactionDTO>> getTransactionHistory(
            String accountNumber,
            LocalDateTime start,
            LocalDateTime end
    ) {
        List<Transaction> history = transactionRepository.findAllAccountNumberAndDateRange(accountNumber, start, end);

        List<TransactionDTO> transactionDTOS = history.stream()
                .map(t -> modelMapper.map(t, TransactionDTO.class))
                .toList();

        return new ApiResponse<>(
                200,
                "Transaction History Retrieved for the Account",
                transactionDTOS
        );
    }

    @Override
    public ApiResponse<List<TransactionDTO>> getMyTransactionHistoryByDirection(
            String accountNumber,
            TransactionDirection direction
    ) {
        List<Transaction> transactions = direction.equals(TransactionDirection.DEBIT)
                ? transactionRepository.findByFromAccountNumber(accountNumber)
                : transactionRepository.findByToAccountNumber(accountNumber);

        List<TransactionDTO> transactionDTOS = transactions.stream()
                .map(t -> modelMapper.map(t, TransactionDTO.class))
                .toList();

        return new ApiResponse<>(
                200,
                "Transaction History Retrieved by direction for the Account",
                transactionDTOS
        );
    }

    private AccountBalanceSnapshot callAccountOperation(
            java.util.function.Supplier<ApiResponse<AccountBalanceSnapshot>> call,
            String operationName
    ) {
        try {
            ApiResponse<AccountBalanceSnapshot> response = call.get();
            if (response == null || response.data() == null) {
                throw new ServiceUnavailableException("User Account Service returned no data");
            }
            return response.data();
        } catch (FeignException exception) {
            if (exception.status() == 400) {
                throw new BadRequestException(operationName + " was rejected by User Account Service");
            }
            if (exception.status() == 403) {
                throw new ForbiddenException("You are not allowed to perform this " + operationName.toLowerCase());
            }
            if (exception.status() == 404) {
                throw new NotFoundException("Account was not found");
            }
            throw new ServiceUnavailableException("User Account Service is unavailable");
        }
    }

    private String generateReference(String prefix) {
        return prefix + "-" + UUID.randomUUID();
    }
}
