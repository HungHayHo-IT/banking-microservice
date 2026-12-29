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
import com.transaction_service.enums.Currency;
import com.transaction_service.enums.TransactionStatus;
import com.transaction_service.exception.BadRequestException;
import com.transaction_service.exception.ConflictException;
import com.transaction_service.exception.ForbiddenException;
import com.transaction_service.feign.AccountFeignClient;
import com.transaction_service.idempotency.IdempotencyRecord;
import com.transaction_service.idempotency.IdempotencyService;
import com.transaction_service.kafka.dto.TransactionCompletedEvent;
import com.transaction_service.kafka.dto.TransactionFailedEvent;
import com.transaction_service.kafka.outbox.OutboxEventService;
import com.transaction_service.ledger.LedgerService;
import com.transaction_service.repository.TransactionRepository;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.core.context.SecurityContextHolder;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class TransferSagaOrchestratorTest {

    private static final String ACCOUNT_CMD_TOPIC = "banking.saga.account.command.v1";
    private static final String FRAUD_CMD_TOPIC = "banking.saga.fraud.command.v1";
    private static final String TX_COMPLETED_TOPIC = "banking.transaction.completed.v1";
    private static final String TX_FAILED_TOPIC = "banking.transaction.failed.v1";
    private static final String CONSUMER_GROUP = "transaction-saga-orchestrator-v1";

    @Mock
    private TransferSagaRepository transferSagaRepository;

    @Mock
    private TransactionRepository transactionRepository;

    @Mock
    private ProcessedEventRepository processedEventRepository;

    @Mock
    private OutboxEventService outboxEventService;

    @Mock
    private IdempotencyService idempotencyService;

    @Mock
    private LedgerService ledgerService;

    @Mock
    private AccountFeignClient accountFeignClient;

    private KafkaTopicProperties topics;
    private TransferSagaOrchestrator orchestrator;

    @BeforeEach
    void setUp() {
        topics = new KafkaTopicProperties();
        topics.setSagaAccountCommand(ACCOUNT_CMD_TOPIC);
        topics.setSagaFraudCommand(FRAUD_CMD_TOPIC);
        topics.setTransactionCompleted(TX_COMPLETED_TOPIC);
        topics.setTransactionFailed(TX_FAILED_TOPIC);

        orchestrator = new TransferSagaOrchestrator(
                transferSagaRepository,
                transactionRepository,
                processedEventRepository,
                outboxEventService,
                idempotencyService,
                ledgerService,
                accountFeignClient,
                topics
        );
    }

    @AfterEach
    void tearDown() {
        SecurityContextHolder.clearContext();
    }

    @Test
    void startTransferSaga_happyPathCreatesPendingTxSagaOutboxAndIdempotencyRecord() {
        setAuth("owner@bank.com", "USER");
        TransferRequest request = transferRequest("1111111111", "2222222222", new BigDecimal("100000"));

        when(idempotencyService.computeRequestHash(request)).thenReturn("hash-1");
        when(idempotencyService.findExisting("idem-1", "POST /api/transactions/transfer", "owner@bank.com", "hash-1"))
                .thenReturn(Optional.empty());
        when(accountFeignClient.getAccountByNumber("1111111111", "corr-1"))
                .thenReturn(new ApiResponse<>(200, "OK", AccountDTO.builder()
                        .accountNumber("1111111111")
                        .ownerEmail("owner@bank.com")
                        .accountStatus(AccountStatus.ACTIVE)
                        .currency(Currency.VND)
                        .build()));
        when(transactionRepository.save(any(Transaction.class))).thenAnswer(inv -> inv.getArgument(0));
        when(transferSagaRepository.save(any(TransferSaga.class))).thenAnswer(inv -> {
            TransferSaga saga = inv.getArgument(0);
            saga.setId(UUID.randomUUID());
            return saga;
        });

        TransferSagaResponse response = orchestrator.startTransferSaga(request, "corr-1", "idem-1");

        assertEquals(TransactionStatus.PENDING, response.getStatus());
        assertEquals(TransferSagaState.RESERVING_FUNDS, response.getSagaState());
        verify(outboxEventService).saveEvent(
                eq(ACCOUNT_CMD_TOPIC),
                eq(response.getReference()),
                eq(AccountSagaCommand.CMD_RESERVE_FUNDS),
                any(AccountSagaCommand.class)
        );
        verify(idempotencyService).saveRecord(
                eq("idem-1"),
                eq("POST /api/transactions/transfer"),
                eq("owner@bank.com"),
                eq("hash-1"),
                eq(response.getReference()),
                eq(202),
                eq(response)
        );
    }

    @Test
    void startTransferSaga_rejectsSelfTransfer() {
        setAuth("owner@bank.com", "USER");
        TransferRequest request = transferRequest("1111111111", "1111111111", new BigDecimal("50000"));

        assertThrows(BadRequestException.class,
                () -> orchestrator.startTransferSaga(request, "corr-1", "idem-1"));
        verifyNoInteractions(accountFeignClient, transactionRepository, transferSagaRepository, outboxEventService);
    }

    @Test
    void startTransferSaga_rejectsNonOwner() {
        setAuth("other@bank.com", "USER");
        TransferRequest request = transferRequest("1111111111", "2222222222", new BigDecimal("50000"));

        when(idempotencyService.computeRequestHash(request)).thenReturn("hash-1");
        when(idempotencyService.findExisting(any(), any(), any(), any())).thenReturn(Optional.empty());
        when(accountFeignClient.getAccountByNumber("1111111111", "corr-1"))
                .thenReturn(new ApiResponse<>(200, "OK", AccountDTO.builder()
                        .accountNumber("1111111111")
                        .ownerEmail("owner@bank.com")
                        .accountStatus(AccountStatus.ACTIVE)
                        .currency(Currency.VND)
                        .build()));

        assertThrows(ForbiddenException.class,
                () -> orchestrator.startTransferSaga(request, "corr-1", "idem-1"));
        verifyNoInteractions(transactionRepository, transferSagaRepository, outboxEventService);
    }

    @Test
    void startTransferSaga_returnsCachedResponseOnIdempotencyHit() {
        setAuth("owner@bank.com", "USER");
        TransferRequest request = transferRequest("1111111111", "2222222222", new BigDecimal("100000"));
        IdempotencyRecord record = IdempotencyRecord.builder().idempotencyKey("idem-1").build();
        TransferSagaResponse cached = TransferSagaResponse.builder().reference("TRF-CACHED").build();

        when(idempotencyService.computeRequestHash(request)).thenReturn("hash-1");
        when(idempotencyService.findExisting("idem-1", "POST /api/transactions/transfer", "owner@bank.com", "hash-1"))
                .thenReturn(Optional.of(record));
        when(idempotencyService.deserializeResponse(record, TransferSagaResponse.class)).thenReturn(cached);

        TransferSagaResponse result = orchestrator.startTransferSaga(request, "corr-1", "idem-1");

        assertEquals("TRF-CACHED", result.getReference());
        verifyNoInteractions(accountFeignClient, transactionRepository, transferSagaRepository, outboxEventService);
    }

    @Test
    void startTransferSaga_propagatesConflictOnDifferentPayload() {
        setAuth("owner@bank.com", "USER");
        TransferRequest request = transferRequest("1111111111", "2222222222", new BigDecimal("100000"));

        when(idempotencyService.computeRequestHash(request)).thenReturn("hash-2");
        when(idempotencyService.findExisting("idem-1", "POST /api/transactions/transfer", "owner@bank.com", "hash-2"))
                .thenThrow(new ConflictException("conflict"));

        assertThrows(ConflictException.class,
                () -> orchestrator.startTransferSaga(request, "corr-1", "idem-1"));
        verifyNoInteractions(accountFeignClient, outboxEventService);
    }

    @Test
    void handleReplies_happyPathFromReservingToCompleted() {
        TransferSaga saga = sampleSaga(TransferSagaState.RESERVING_FUNDS, false, false);
        Transaction tx = sampleTransaction(saga.getTransactionReference(), TransactionStatus.PENDING);

        when(processedEventRepository.existsByEventIdAndConsumerGroup(any(), eq(CONSUMER_GROUP))).thenReturn(false);
        when(transferSagaRepository.findByTransactionReference(saga.getTransactionReference())).thenReturn(Optional.of(saga));
        when(transactionRepository.findByReference(saga.getTransactionReference())).thenReturn(Optional.of(tx));

        UUID holdId = UUID.randomUUID();
        orchestrator.handleReply(TransferSagaReply.builder()
                .eventId(UUID.randomUUID())
                .transactionReference(saga.getTransactionReference())
                .replyType(TransferSagaReply.REPLY_FUNDS_RESERVED)
                .holdId(holdId)
                .success(true)
                .build(), CONSUMER_GROUP);

        assertEquals(TransferSagaState.CHECKING_FRAUD, saga.getState());
        assertTrue(saga.isFundsReserved());
        assertEquals(holdId, saga.getHoldId());
        assertEquals(TransactionStatus.PROCESSING, tx.getTransactionStatus());
        verify(outboxEventService).saveEvent(
                eq(FRAUD_CMD_TOPIC), eq(saga.getTransactionReference()),
                eq(FraudSagaCommand.CMD_VALIDATE_FRAUD_LIMIT), any(FraudSagaCommand.class));

        orchestrator.handleReply(TransferSagaReply.builder()
                .eventId(UUID.randomUUID())
                .transactionReference(saga.getTransactionReference())
                .replyType(TransferSagaReply.REPLY_FRAUD_APPROVED)
                .success(true)
                .build(), CONSUMER_GROUP);

        assertEquals(TransferSagaState.SETTLING_TRANSFER, saga.getState());
        assertTrue(saga.isLimitReserved());
        verify(outboxEventService).saveEvent(
                eq(ACCOUNT_CMD_TOPIC), eq(saga.getTransactionReference()),
                eq(AccountSagaCommand.CMD_SETTLE_TRANSFER), any(AccountSagaCommand.class));

        AccountBalanceSnapshot debit = AccountBalanceSnapshot.builder()
                .accountNumber("1111111111").email("a@bank.com").firstName("A")
                .currentBalance(new BigDecimal("900000")).build();
        AccountBalanceSnapshot credit = AccountBalanceSnapshot.builder()
                .accountNumber("2222222222").email("b@bank.com").firstName("B")
                .currentBalance(new BigDecimal("1100000")).build();

        orchestrator.handleReply(TransferSagaReply.builder()
                .eventId(UUID.randomUUID())
                .transactionReference(saga.getTransactionReference())
                .replyType(TransferSagaReply.REPLY_TRANSFER_SETTLED)
                .debitAccount(debit)
                .creditAccount(credit)
                .success(true)
                .build(), CONSUMER_GROUP);

        assertEquals(TransferSagaState.COMPLETED, saga.getState());
        assertFalse(saga.isFundsReserved());
        assertEquals(TransactionStatus.SUCCESS, tx.getTransactionStatus());
        verify(ledgerService).recordTransferEntries(
                saga.getTransactionReference(),
                "1111111111", new BigDecimal("900000"),
                "2222222222", new BigDecimal("1100000"),
                new BigDecimal("100000"), "VND"
        );
        verify(outboxEventService).saveEvent(
                eq(TX_COMPLETED_TOPIC), eq(saga.getTransactionReference()),
                eq("banking.transaction.completed"), any(TransactionCompletedEvent.class));
    }

    @Test
    void handleReply_fundsReserveFailedMarksFailed() {
        TransferSaga saga = sampleSaga(TransferSagaState.RESERVING_FUNDS, false, false);
        Transaction tx = sampleTransaction(saga.getTransactionReference(), TransactionStatus.PENDING);

        when(processedEventRepository.existsByEventIdAndConsumerGroup(any(), eq(CONSUMER_GROUP))).thenReturn(false);
        when(transferSagaRepository.findByTransactionReference(saga.getTransactionReference())).thenReturn(Optional.of(saga));
        when(transactionRepository.findByReference(saga.getTransactionReference())).thenReturn(Optional.of(tx));

        orchestrator.handleReply(TransferSagaReply.builder()
                .eventId(UUID.randomUUID())
                .transactionReference(saga.getTransactionReference())
                .replyType(TransferSagaReply.REPLY_FUNDS_RESERVE_FAILED)
                .reason("INSUFFICIENT_AVAILABLE_BALANCE")
                .success(false)
                .build(), CONSUMER_GROUP);

        assertEquals(TransferSagaState.FAILED, saga.getState());
        assertEquals("INSUFFICIENT_AVAILABLE_BALANCE", saga.getFailureReason());
        assertEquals(TransactionStatus.FAILED, tx.getTransactionStatus());
        verify(outboxEventService).saveEvent(
                eq(TX_FAILED_TOPIC), eq(saga.getTransactionReference()),
                eq("banking.transaction.failed"), any(TransactionFailedEvent.class));
    }

    @Test
    void handleReplies_fraudRejectedCompensatesFundsThenCompletes() {
        TransferSaga saga = sampleSaga(TransferSagaState.CHECKING_FRAUD, true, false);
        Transaction tx = sampleTransaction(saga.getTransactionReference(), TransactionStatus.PROCESSING);

        when(processedEventRepository.existsByEventIdAndConsumerGroup(any(), eq(CONSUMER_GROUP))).thenReturn(false);
        when(transferSagaRepository.findByTransactionReference(saga.getTransactionReference())).thenReturn(Optional.of(saga));
        when(transactionRepository.findByReference(saga.getTransactionReference())).thenReturn(Optional.of(tx));

        orchestrator.handleReply(TransferSagaReply.builder()
                .eventId(UUID.randomUUID())
                .transactionReference(saga.getTransactionReference())
                .replyType(TransferSagaReply.REPLY_FRAUD_REJECTED)
                .reason("ACCOUNT_BLACKLISTED")
                .success(false)
                .build(), CONSUMER_GROUP);

        assertEquals(TransferSagaState.COMPENSATING_FUNDS, saga.getState());
        verify(outboxEventService).saveEvent(
                eq(ACCOUNT_CMD_TOPIC), eq(saga.getTransactionReference()),
                eq(AccountSagaCommand.CMD_RELEASE_FUNDS), any(AccountSagaCommand.class));

        orchestrator.handleReply(TransferSagaReply.builder()
                .eventId(UUID.randomUUID())
                .transactionReference(saga.getTransactionReference())
                .replyType(TransferSagaReply.REPLY_FUNDS_RELEASED)
                .success(true)
                .build(), CONSUMER_GROUP);

        assertEquals(TransferSagaState.COMPENSATED, saga.getState());
        assertEquals(TransactionStatus.COMPENSATED, tx.getTransactionStatus());
        assertEquals("ACCOUNT_BLACKLISTED", tx.getFailureReason());
        ArgumentCaptor<TransactionFailedEvent> captor = ArgumentCaptor.forClass(TransactionFailedEvent.class);
        verify(outboxEventService).saveEvent(
                eq(TX_FAILED_TOPIC), eq(saga.getTransactionReference()),
                eq("banking.transaction.failed"), captor.capture());
        assertEquals("COMPENSATED", captor.getValue().getStatus());
    }

    @Test
    void handleReplies_settleFailedCompensatesBothBeforeMarkingCompensated() {
        TransferSaga saga = sampleSaga(TransferSagaState.SETTLING_TRANSFER, true, true);
        Transaction tx = sampleTransaction(saga.getTransactionReference(), TransactionStatus.PROCESSING);

        when(processedEventRepository.existsByEventIdAndConsumerGroup(any(), eq(CONSUMER_GROUP))).thenReturn(false);
        when(transferSagaRepository.findByTransactionReference(saga.getTransactionReference())).thenReturn(Optional.of(saga));
        when(transactionRepository.findByReference(saga.getTransactionReference())).thenReturn(Optional.of(tx));

        orchestrator.handleReply(TransferSagaReply.builder()
                .eventId(UUID.randomUUID())
                .transactionReference(saga.getTransactionReference())
                .replyType(TransferSagaReply.REPLY_TRANSFER_SETTLE_FAILED)
                .reason("DESTINATION_ACCOUNT_NOT_ACTIVE")
                .success(false)
                .build(), CONSUMER_GROUP);

        assertEquals(TransferSagaState.COMPENSATING_ALL, saga.getState());
        verify(outboxEventService).saveEvent(
                eq(ACCOUNT_CMD_TOPIC), eq(saga.getTransactionReference()),
                eq(AccountSagaCommand.CMD_RELEASE_FUNDS), any(AccountSagaCommand.class));
        verify(outboxEventService).saveEvent(
                eq(FRAUD_CMD_TOPIC), eq(saga.getTransactionReference()),
                eq(FraudSagaCommand.CMD_COMPENSATE_DAILY_LIMIT), any(FraudSagaCommand.class));

        orchestrator.handleReply(TransferSagaReply.builder()
                .eventId(UUID.randomUUID())
                .transactionReference(saga.getTransactionReference())
                .replyType(TransferSagaReply.REPLY_FUNDS_RELEASED)
                .success(true)
                .build(), CONSUMER_GROUP);

        assertEquals(TransferSagaState.COMPENSATING_ALL, saga.getState());
        assertFalse(saga.isFundsReserved());
        assertTrue(saga.isLimitReserved());
        verify(outboxEventService, never()).saveEvent(
                eq(TX_FAILED_TOPIC), anyString(), anyString(), any());

        orchestrator.handleReply(TransferSagaReply.builder()
                .eventId(UUID.randomUUID())
                .transactionReference(saga.getTransactionReference())
                .replyType(TransferSagaReply.REPLY_LIMIT_COMPENSATED)
                .success(true)
                .build(), CONSUMER_GROUP);

        assertEquals(TransferSagaState.COMPENSATED, saga.getState());
        assertFalse(saga.isLimitReserved());
        assertEquals(TransactionStatus.COMPENSATED, tx.getTransactionStatus());
        verify(outboxEventService).saveEvent(
                eq(TX_FAILED_TOPIC), eq(saga.getTransactionReference()),
                eq("banking.transaction.failed"), any(TransactionFailedEvent.class));
    }

    @Test
    void handleReply_ignoresDuplicateEventId() {
        UUID eventId = UUID.randomUUID();
        when(processedEventRepository.existsByEventIdAndConsumerGroup(eventId, CONSUMER_GROUP)).thenReturn(true);

        orchestrator.handleReply(TransferSagaReply.builder()
                .eventId(eventId)
                .transactionReference("TRF-DUP")
                .replyType(TransferSagaReply.REPLY_FUNDS_RESERVED)
                .build(), CONSUMER_GROUP);

        verifyNoInteractions(transferSagaRepository, transactionRepository, outboxEventService, ledgerService);
        verify(processedEventRepository, never()).save(any(ProcessedEvent.class));
    }

    @Test
    void recoverTimedOutSagas_compensatesOrFailsBasedOnState() {
        TransferSaga fraudTimeout = sampleSaga(TransferSagaState.CHECKING_FRAUD, true, false);
        fraudTimeout.setTransactionReference("TRF-T1");
        TransferSaga settleTimeout = sampleSaga(TransferSagaState.SETTLING_TRANSFER, true, true);
        settleTimeout.setTransactionReference("TRF-T2");
        TransferSaga reserveTimeout = sampleSaga(TransferSagaState.RESERVING_FUNDS, false, false);
        reserveTimeout.setTransactionReference("TRF-T3");
        Transaction reserveTx = sampleTransaction("TRF-T3", TransactionStatus.PENDING);

        when(transferSagaRepository.findByStateInAndExpiresAtBefore(any(), any()))
                .thenReturn(List.of(fraudTimeout, settleTimeout, reserveTimeout));
        when(transactionRepository.findByReference("TRF-T1")).thenReturn(Optional.empty());
        when(transactionRepository.findByReference("TRF-T2")).thenReturn(Optional.empty());
        when(transactionRepository.findByReference("TRF-T3")).thenReturn(Optional.of(reserveTx));

        orchestrator.recoverTimedOutSagas();

        assertEquals(TransferSagaState.COMPENSATING_FUNDS, fraudTimeout.getState());
        verify(outboxEventService).saveEvent(
                eq(ACCOUNT_CMD_TOPIC), eq("TRF-T1"), eq(AccountSagaCommand.CMD_RELEASE_FUNDS), any());

        assertEquals(TransferSagaState.COMPENSATING_ALL, settleTimeout.getState());
        verify(outboxEventService).saveEvent(
                eq(ACCOUNT_CMD_TOPIC), eq("TRF-T2"), eq(AccountSagaCommand.CMD_RELEASE_FUNDS), any());
        verify(outboxEventService).saveEvent(
                eq(FRAUD_CMD_TOPIC), eq("TRF-T2"), eq(FraudSagaCommand.CMD_COMPENSATE_DAILY_LIMIT), any());

        assertEquals(TransferSagaState.FAILED, reserveTimeout.getState());
        assertEquals("SAGA_TIMEOUT", reserveTimeout.getFailureReason());
        assertEquals(TransactionStatus.FAILED, reserveTx.getTransactionStatus());
        verify(outboxEventService).saveEvent(
                eq(TX_FAILED_TOPIC), eq("TRF-T3"), eq("banking.transaction.failed"), any());
    }

    @Test
    void getSagaStatus_allowsOwnerAndAdminAndRejectsStranger() {
        TransferSaga saga = sampleSaga(TransferSagaState.CHECKING_FRAUD, true, false);
        when(transferSagaRepository.findByTransactionReference(saga.getTransactionReference()))
                .thenReturn(Optional.of(saga));
        when(transactionRepository.findByReference(saga.getTransactionReference()))
                .thenReturn(Optional.of(sampleTransaction(saga.getTransactionReference(), TransactionStatus.PROCESSING)));

        setAuth("owner@bank.com", "USER");
        TransferSagaResponse ownerView = orchestrator.getSagaStatus(saga.getTransactionReference());
        assertEquals(TransferSagaState.CHECKING_FRAUD, ownerView.getSagaState());

        setAuth("admin@bank.com", "ADMIN");
        TransferSagaResponse adminView = orchestrator.getSagaStatus(saga.getTransactionReference());
        assertEquals(TransferSagaState.CHECKING_FRAUD, adminView.getSagaState());

        setAuth("stranger@bank.com", "USER");
        assertThrows(ForbiddenException.class, () -> orchestrator.getSagaStatus(saga.getTransactionReference()));
    }

    private TransferRequest transferRequest(String from, String to, BigDecimal amount) {
        TransferRequest req = new TransferRequest();
        req.setFromAccountNumber(from);
        req.setToAccountNumber(to);
        req.setAmount(amount);
        req.setDescription("test transfer");
        return req;
    }

    private TransferSaga sampleSaga(TransferSagaState state, boolean fundsReserved, boolean limitReserved) {
        LocalDateTime now = LocalDateTime.now();
        return TransferSaga.builder()
                .id(UUID.randomUUID())
                .transactionReference("TRF-1000")
                .fromAccountNumber("1111111111")
                .toAccountNumber("2222222222")
                .amount(new BigDecimal("100000"))
                .currency("VND")
                .description("test transfer")
                .initiatedBy("owner@bank.com")
                .correlationId("corr-1")
                .state(state)
                .fundsReserved(fundsReserved)
                .limitReserved(limitReserved)
                .createdAt(now)
                .updatedAt(now)
                .expiresAt(now.plusMinutes(2))
                .build();
    }

    private Transaction sampleTransaction(String ref, TransactionStatus status) {
        return Transaction.builder()
                .reference(ref)
                .fromAccountNumber("1111111111")
                .toAccountNumber("2222222222")
                .amount(new BigDecimal("100000"))
                .currency(Currency.VND)
                .transactionStatus(status)
                .createdAt(LocalDateTime.now())
                .build();
    }

    private void setAuth(String email, String authority) {
        SecurityContextHolder.getContext().setAuthentication(
                new UsernamePasswordAuthenticationToken(
                        email, null, List.of(new SimpleGrantedAuthority(authority))
                )
        );
    }
}
