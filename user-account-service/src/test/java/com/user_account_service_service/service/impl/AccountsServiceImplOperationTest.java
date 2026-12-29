package com.user_account_service_service.service.impl;

import com.user_account_service_service.dto.AccountBalanceSnapshot;
import com.user_account_service_service.dto.ApiResponse;
import com.user_account_service_service.dto.InternalBalanceOperationRequest;
import com.user_account_service_service.entity.Account;
import com.user_account_service_service.entity.AccountOperationLog;
import com.user_account_service_service.entity.User;
import com.user_account_service_service.enums.AccountStatus;
import com.user_account_service_service.enums.Currency;
import com.user_account_service_service.exceptions.BadRequestException;
import com.user_account_service_service.repository.AccountOperationLogRepository;
import com.user_account_service_service.repository.AccountRepository;
import com.user_account_service_service.repository.UserRepository;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.modelmapper.ModelMapper;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.context.SecurityContextHolder;

import java.math.BigDecimal;
import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class AccountsServiceImplOperationTest {

    @Mock
    private AccountRepository accountRepository;
    @Mock
    private AccountOperationLogRepository operationLogRepository;
    @Mock
    private UserRepository userRepository;
    @Mock
    private ModelMapper modelMapper;

    @InjectMocks
    private AccountsServiceImpl accountsService;

    private Account account;

    @BeforeEach
    void setUp() {
        account = Account.builder()
                .id(1L)
                .accountNumber("0000000001")
                .balance(new BigDecimal("1000000"))
                .reservedBalance(BigDecimal.ZERO)
                .currency(Currency.VND)
                .accountStatus(AccountStatus.ACTIVE)
                .user(User.builder().email("alice@example.com").firstName("Alice").build())
                .build();

        SecurityContextHolder.getContext().setAuthentication(
                new UsernamePasswordAuthenticationToken("alice@example.com", null, List.of())
        );
    }

    @AfterEach
    void tearDown() {
        SecurityContextHolder.clearContext();
    }

    @Test
    void deposit_updatesBalanceAndSavesOperationLog() {
        InternalBalanceOperationRequest request = InternalBalanceOperationRequest.builder()
                .reference("DEP-1")
                .accountNumber("0000000001")
                .amount(new BigDecimal("250000"))
                .description("Cash deposit")
                .build();
        when(operationLogRepository.findByReference("DEP-1")).thenReturn(Optional.empty());
        when(accountRepository.findByAccountNumberForUpdate("0000000001")).thenReturn(Optional.of(account));

        ApiResponse<AccountBalanceSnapshot> response = accountsService.deposit(request, "corr-1");

        assertEquals(200, response.statusCode());
        assertEquals(new BigDecimal("1250000"), account.getBalance());
        assertEquals(new BigDecimal("1250000"), response.data().getCurrentBalance());
        verify(accountRepository).save(account);
        verify(operationLogRepository).save(any(AccountOperationLog.class));
    }

    @Test
    void deposit_ignoresDuplicateReference() {
        InternalBalanceOperationRequest request = InternalBalanceOperationRequest.builder()
                .reference("DEP-DUP")
                .accountNumber("0000000001")
                .amount(new BigDecimal("250000"))
                .build();
        when(operationLogRepository.findByReference("DEP-DUP"))
                .thenReturn(Optional.of(AccountOperationLog.builder().reference("DEP-DUP").build()));
        when(accountRepository.findByAccountNumber("0000000001")).thenReturn(Optional.of(account));

        ApiResponse<AccountBalanceSnapshot> response = accountsService.deposit(request, "corr-2");

        assertEquals(200, response.statusCode());
        assertEquals(new BigDecimal("1000000"), account.getBalance());
        verify(accountRepository, never()).findByAccountNumberForUpdate(any());
        verify(operationLogRepository, never()).save(any());
    }

    @Test
    void withdraw_succeedsWhenAvailableBalanceSufficient() {
        account.setReservedBalance(new BigDecimal("200000"));
        InternalBalanceOperationRequest request = InternalBalanceOperationRequest.builder()
                .reference("WDR-1")
                .accountNumber("0000000001")
                .amount(new BigDecimal("500000"))
                .build();
        when(operationLogRepository.findByReference("WDR-1")).thenReturn(Optional.empty());
        when(accountRepository.findByAccountNumberForUpdate("0000000001")).thenReturn(Optional.of(account));

        ApiResponse<AccountBalanceSnapshot> response = accountsService.withdraw(request, "corr-3");

        assertEquals(200, response.statusCode());
        assertEquals(new BigDecimal("500000"), account.getBalance());
        assertEquals(new BigDecimal("500000"), response.data().getCurrentBalance());
        verify(operationLogRepository).save(any(AccountOperationLog.class));
    }

    @Test
    void withdraw_failsWhenReservedBalanceReducesAvailableBalance() {
        account.setReservedBalance(new BigDecimal("700000"));
        InternalBalanceOperationRequest request = InternalBalanceOperationRequest.builder()
                .reference("WDR-2")
                .accountNumber("0000000001")
                .amount(new BigDecimal("500000"))
                .build();
        when(operationLogRepository.findByReference("WDR-2")).thenReturn(Optional.empty());
        when(accountRepository.findByAccountNumberForUpdate("0000000001")).thenReturn(Optional.of(account));

        assertThrows(BadRequestException.class, () -> accountsService.withdraw(request, "corr-4"));
        assertEquals(new BigDecimal("1000000"), account.getBalance());
        verify(operationLogRepository, never()).save(any());
    }
}
