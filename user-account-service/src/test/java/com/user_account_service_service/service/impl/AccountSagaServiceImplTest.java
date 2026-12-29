package com.user_account_service_service.service.impl;

import com.user_account_service_service.entity.Account;
import com.user_account_service_service.entity.AccountHold;
import com.user_account_service_service.entity.ProcessedEvent;
import com.user_account_service_service.entity.User;
import com.user_account_service_service.enums.AccountHoldStatus;
import com.user_account_service_service.enums.AccountStatus;
import com.user_account_service_service.enums.Currency;
import com.user_account_service_service.kafka.dto.AccountSagaCommand;
import com.user_account_service_service.kafka.dto.TransferSagaReply;
import com.user_account_service_service.kafka.service.AccountEventPublisher;
import com.user_account_service_service.repository.AccountHoldRepository;
import com.user_account_service_service.repository.AccountRepository;
import com.user_account_service_service.repository.ProcessedEventRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class AccountSagaServiceImplTest {

    private static final String CONSUMER_GROUP = "account-group";

    @Mock
    private AccountRepository accountRepository;
    @Mock
    private AccountHoldRepository accountHoldRepository;
    @Mock
    private ProcessedEventRepository processedEventRepository;
    @Mock
    private AccountEventPublisher eventPublisher;

    @InjectMocks
    private AccountSagaServiceImpl accountSagaService;

    private Account sourceAccount;
    private Account destAccount;
    private UUID sagaId;

    @BeforeEach
    void setUp() {
        sagaId = UUID.randomUUID();
        sourceAccount = Account.builder()
                .id(1L)
                .accountNumber("0000000001")
                .balance(new BigDecimal("1000000"))
                .reservedBalance(BigDecimal.ZERO)
                .currency(Currency.VND)
                .accountStatus(AccountStatus.ACTIVE)
                .user(User.builder().email("alice@example.com").firstName("Alice").build())
                .build();

        destAccount = Account.builder()
                .id(2L)
                .accountNumber("0000000002")
                .balance(new BigDecimal("200000"))
                .reservedBalance(BigDecimal.ZERO)
                .currency(Currency.VND)
                .accountStatus(AccountStatus.ACTIVE)
                .user(User.builder().email("bob@example.com").firstName("Bob").build())
                .build();
    }

    @Test
    void reserveFunds_succeedsWhenAvailableBalanceSufficient() {
        AccountSagaCommand cmd = command(AccountSagaServiceImpl.CMD_RESERVE_FUNDS, "TRF-1", new BigDecimal("300000"));
        when(processedEventRepository.existsByEventIdAndConsumerGroup(cmd.getEventId(), CONSUMER_GROUP)).thenReturn(false);
        when(accountHoldRepository.findByTransactionReference("TRF-1")).thenReturn(Optional.empty());
        when(accountRepository.findByAccountNumberForUpdate("0000000001")).thenReturn(Optional.of(sourceAccount));
        when(accountHoldRepository.save(any(AccountHold.class))).thenAnswer(inv -> {
            AccountHold hold = inv.getArgument(0);
            hold.setId(UUID.randomUUID());
            return hold;
        });

        accountSagaService.handleCommand(cmd, CONSUMER_GROUP);

        assertEquals(new BigDecimal("300000"), sourceAccount.getReservedBalance());
        assertEquals(new BigDecimal("700000"), sourceAccount.getAvailableBalance());

        TransferSagaReply reply = captureReply();
        assertTrue(reply.isSuccess());
        assertEquals(AccountSagaServiceImpl.REPLY_FUNDS_RESERVED, reply.getReplyType());
        assertNotNull(reply.getHoldId());
        verify(processedEventRepository).save(any(ProcessedEvent.class));
    }

    @Test
    void reserveFunds_failsWhenAvailableBalanceInsufficient() {
        sourceAccount.setReservedBalance(new BigDecimal("800000"));
        AccountSagaCommand cmd = command(AccountSagaServiceImpl.CMD_RESERVE_FUNDS, "TRF-2", new BigDecimal("300000"));
        when(processedEventRepository.existsByEventIdAndConsumerGroup(cmd.getEventId(), CONSUMER_GROUP)).thenReturn(false);
        when(accountHoldRepository.findByTransactionReference("TRF-2")).thenReturn(Optional.empty());
        when(accountRepository.findByAccountNumberForUpdate("0000000001")).thenReturn(Optional.of(sourceAccount));

        accountSagaService.handleCommand(cmd, CONSUMER_GROUP);

        assertEquals(new BigDecimal("800000"), sourceAccount.getReservedBalance());
        verify(accountHoldRepository, never()).save(any());

        TransferSagaReply reply = captureReply();
        assertFalse(reply.isSuccess());
        assertEquals(AccountSagaServiceImpl.REPLY_FUNDS_RESERVE_FAILED, reply.getReplyType());
        assertEquals("INSUFFICIENT_AVAILABLE_BALANCE", reply.getReason());
    }

    @Test
    void reserveFunds_isIdempotentWhenHoldAlreadyReserved() {
        UUID existingHoldId = UUID.randomUUID();
        AccountHold hold = AccountHold.builder()
                .id(existingHoldId)
                .transactionReference("TRF-3")
                .accountNumber("0000000001")
                .amount(new BigDecimal("300000"))
                .status(AccountHoldStatus.RESERVED)
                .build();
        AccountSagaCommand cmd = command(AccountSagaServiceImpl.CMD_RESERVE_FUNDS, "TRF-3", new BigDecimal("300000"));
        when(processedEventRepository.existsByEventIdAndConsumerGroup(cmd.getEventId(), CONSUMER_GROUP)).thenReturn(false);
        when(accountHoldRepository.findByTransactionReference("TRF-3")).thenReturn(Optional.of(hold));

        accountSagaService.handleCommand(cmd, CONSUMER_GROUP);

        verify(accountRepository, never()).findByAccountNumberForUpdate(any());
        TransferSagaReply reply = captureReply();
        assertTrue(reply.isSuccess());
        assertEquals(AccountSagaServiceImpl.REPLY_FUNDS_RESERVED, reply.getReplyType());
        assertEquals(existingHoldId, reply.getHoldId());
    }

    @Test
    void settleTransfer_capturesHoldAndMovesBalances() {
        sourceAccount.setReservedBalance(new BigDecimal("300000"));
        AccountHold hold = AccountHold.builder()
                .id(UUID.randomUUID())
                .transactionReference("TRF-4")
                .accountNumber("0000000001")
                .amount(new BigDecimal("300000"))
                .status(AccountHoldStatus.RESERVED)
                .createdAt(LocalDateTime.now())
                .updatedAt(LocalDateTime.now())
                .build();
        AccountSagaCommand cmd = command(AccountSagaServiceImpl.CMD_SETTLE_TRANSFER, "TRF-4", new BigDecimal("300000"));
        when(processedEventRepository.existsByEventIdAndConsumerGroup(cmd.getEventId(), CONSUMER_GROUP)).thenReturn(false);
        when(accountHoldRepository.findByTransactionReference("TRF-4")).thenReturn(Optional.of(hold));
        when(accountRepository.findByAccountNumberForUpdate("0000000001")).thenReturn(Optional.of(sourceAccount));
        when(accountRepository.findByAccountNumberForUpdate("0000000002")).thenReturn(Optional.of(destAccount));

        accountSagaService.handleCommand(cmd, CONSUMER_GROUP);

        assertEquals(new BigDecimal("700000"), sourceAccount.getBalance());
        assertEquals(BigDecimal.ZERO, sourceAccount.getReservedBalance());
        assertEquals(new BigDecimal("500000"), destAccount.getBalance());
        assertEquals(AccountHoldStatus.CAPTURED, hold.getStatus());

        TransferSagaReply reply = captureReply();
        assertTrue(reply.isSuccess());
        assertEquals(AccountSagaServiceImpl.REPLY_TRANSFER_SETTLED, reply.getReplyType());
        assertEquals(new BigDecimal("700000"), reply.getDebitAccount().getCurrentBalance());
        assertEquals(new BigDecimal("500000"), reply.getCreditAccount().getCurrentBalance());
    }

    @Test
    void settleTransfer_failsWhenDestinationFrozen() {
        sourceAccount.setReservedBalance(new BigDecimal("300000"));
        destAccount.setAccountStatus(AccountStatus.FROZEN);
        AccountHold hold = AccountHold.builder()
                .id(UUID.randomUUID())
                .transactionReference("TRF-5")
                .accountNumber("0000000001")
                .amount(new BigDecimal("300000"))
                .status(AccountHoldStatus.RESERVED)
                .build();
        AccountSagaCommand cmd = command(AccountSagaServiceImpl.CMD_SETTLE_TRANSFER, "TRF-5", new BigDecimal("300000"));
        when(processedEventRepository.existsByEventIdAndConsumerGroup(cmd.getEventId(), CONSUMER_GROUP)).thenReturn(false);
        when(accountHoldRepository.findByTransactionReference("TRF-5")).thenReturn(Optional.of(hold));
        when(accountRepository.findByAccountNumberForUpdate("0000000001")).thenReturn(Optional.of(sourceAccount));
        when(accountRepository.findByAccountNumberForUpdate("0000000002")).thenReturn(Optional.of(destAccount));

        accountSagaService.handleCommand(cmd, CONSUMER_GROUP);

        assertEquals(new BigDecimal("1000000"), sourceAccount.getBalance());
        assertEquals(AccountHoldStatus.RESERVED, hold.getStatus());

        TransferSagaReply reply = captureReply();
        assertFalse(reply.isSuccess());
        assertEquals(AccountSagaServiceImpl.REPLY_TRANSFER_SETTLE_FAILED, reply.getReplyType());
        assertEquals("DESTINATION_ACCOUNT_NOT_ACTIVE", reply.getReason());
    }

    @Test
    void settleTransfer_isIdempotentWhenAlreadyCaptured() {
        AccountHold hold = AccountHold.builder()
                .id(UUID.randomUUID())
                .transactionReference("TRF-6")
                .accountNumber("0000000001")
                .amount(new BigDecimal("300000"))
                .status(AccountHoldStatus.CAPTURED)
                .build();
        AccountSagaCommand cmd = command(AccountSagaServiceImpl.CMD_SETTLE_TRANSFER, "TRF-6", new BigDecimal("300000"));
        when(processedEventRepository.existsByEventIdAndConsumerGroup(cmd.getEventId(), CONSUMER_GROUP)).thenReturn(false);
        when(accountHoldRepository.findByTransactionReference("TRF-6")).thenReturn(Optional.of(hold));
        when(accountRepository.findByAccountNumber("0000000001")).thenReturn(Optional.of(sourceAccount));
        when(accountRepository.findByAccountNumber("0000000002")).thenReturn(Optional.of(destAccount));

        accountSagaService.handleCommand(cmd, CONSUMER_GROUP);

        verify(accountRepository, never()).findByAccountNumberForUpdate(any());
        TransferSagaReply reply = captureReply();
        assertTrue(reply.isSuccess());
        assertEquals(AccountSagaServiceImpl.REPLY_TRANSFER_SETTLED, reply.getReplyType());
    }

    @Test
    void releaseFunds_releasesReservedAmount() {
        sourceAccount.setReservedBalance(new BigDecimal("300000"));
        AccountHold hold = AccountHold.builder()
                .id(UUID.randomUUID())
                .transactionReference("TRF-7")
                .accountNumber("0000000001")
                .amount(new BigDecimal("300000"))
                .status(AccountHoldStatus.RESERVED)
                .build();
        AccountSagaCommand cmd = command(AccountSagaServiceImpl.CMD_RELEASE_FUNDS, "TRF-7", new BigDecimal("300000"));
        when(processedEventRepository.existsByEventIdAndConsumerGroup(cmd.getEventId(), CONSUMER_GROUP)).thenReturn(false);
        when(accountHoldRepository.findByTransactionReference("TRF-7")).thenReturn(Optional.of(hold));
        when(accountRepository.findByAccountNumberForUpdate("0000000001")).thenReturn(Optional.of(sourceAccount));

        accountSagaService.handleCommand(cmd, CONSUMER_GROUP);

        assertEquals(BigDecimal.ZERO, sourceAccount.getReservedBalance());
        assertEquals(AccountHoldStatus.RELEASED, hold.getStatus());

        TransferSagaReply reply = captureReply();
        assertTrue(reply.isSuccess());
        assertEquals(AccountSagaServiceImpl.REPLY_FUNDS_RELEASED, reply.getReplyType());
    }

    @Test
    void releaseFunds_isIdempotentWhenHoldMissing() {
        AccountSagaCommand cmd = command(AccountSagaServiceImpl.CMD_RELEASE_FUNDS, "TRF-8", new BigDecimal("300000"));
        when(processedEventRepository.existsByEventIdAndConsumerGroup(cmd.getEventId(), CONSUMER_GROUP)).thenReturn(false);
        when(accountHoldRepository.findByTransactionReference("TRF-8")).thenReturn(Optional.empty());

        accountSagaService.handleCommand(cmd, CONSUMER_GROUP);

        verify(accountRepository, never()).findByAccountNumberForUpdate(any());
        TransferSagaReply reply = captureReply();
        assertTrue(reply.isSuccess());
        assertEquals(AccountSagaServiceImpl.REPLY_FUNDS_RELEASED, reply.getReplyType());
    }

    @Test
    void handleCommand_skipsDuplicateEventId() {
        AccountSagaCommand cmd = command(AccountSagaServiceImpl.CMD_RESERVE_FUNDS, "TRF-DUP", new BigDecimal("100000"));
        when(processedEventRepository.existsByEventIdAndConsumerGroup(cmd.getEventId(), CONSUMER_GROUP)).thenReturn(true);

        accountSagaService.handleCommand(cmd, CONSUMER_GROUP);

        verifyNoInteractions(accountHoldRepository, accountRepository, eventPublisher);
        verify(processedEventRepository, never()).save(any());
    }

    private AccountSagaCommand command(String type, String ref, BigDecimal amount) {
        return AccountSagaCommand.builder()
                .eventId(UUID.randomUUID())
                .commandType(type)
                .sagaId(sagaId)
                .transactionReference(ref)
                .fromAccountNumber("0000000001")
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
