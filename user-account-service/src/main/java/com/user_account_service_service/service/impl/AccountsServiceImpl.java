package com.user_account_service_service.service.impl;

import com.user_account_service_service.dto.*;
import com.user_account_service_service.entity.Account;
import com.user_account_service_service.entity.AccountOperationLog;
import com.user_account_service_service.entity.User;
import com.user_account_service_service.enums.AccountStatus;
import com.user_account_service_service.exceptions.BadRequestException;
import com.user_account_service_service.exceptions.ForbiddenException;
import com.user_account_service_service.exceptions.NotFoundException;
import com.user_account_service_service.repository.AccountOperationLogRepository;
import com.user_account_service_service.repository.AccountRepository;
import com.user_account_service_service.repository.UserRepository;
import com.user_account_service_service.service.AccountsService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.modelmapper.ModelMapper;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.http.HttpStatus;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Objects;

@Service
@RequiredArgsConstructor
@Slf4j
public class AccountsServiceImpl implements AccountsService {

    private final AccountRepository accountRepository;
    private final AccountOperationLogRepository operationLogRepository;
    private final UserRepository userRepository;
    private final ModelMapper modelMapper;

    @Override
    public ApiResponse<AccountDTO> getMyAccount() {
        String email = Objects.requireNonNull(SecurityContextHolder.getContext().getAuthentication().getName());

        User user = userRepository.findByEmail(email).orElseThrow(()->new NotFoundException("not found user"));

        Account account = accountRepository.findByUser(user).orElseThrow(()->new NotFoundException("not account for you"));

        return new ApiResponse<>(
                HttpStatus.OK.value(),
                "Account Retrieved",
                toAccountDTO(account)
        );
    }

    @Override
    public ApiResponse<AccountDTO> getAccountNumber(String accountNumber ,String correlationId) {

        Account account = accountRepository.findByAccountNumber(accountNumber)
                .orElseThrow(()-> new NotFoundException("Account Not Found"));

        return new ApiResponse<>(
                HttpStatus.OK.value(),
                "Account Retrieved",
                toAccountDTO(account)
        );

    }

    @Override
    public ApiResponse<AccountDTO> changeAccountStatus(String accountNumber, AccountStatus status) {

        Account account = accountRepository.findByAccountNumber(accountNumber)
                .orElseThrow(()-> new NotFoundException("Account Not Found"));

        account.setAccountStatus(status);
        Account savedAccount = accountRepository.save(account);

        return new ApiResponse<>(
                HttpStatus.OK.value(),
                "Account Status Updated Successfully",
                toAccountDTO(savedAccount)
        );
    }
    @Override
    public ApiResponse<Page<AccountDTO>> getAllAccounts(Pageable pageable) {

        Pageable sortedPageable = PageRequest.of(
                pageable.getPageNumber(),
                pageable.getPageSize(),
                Sort.by("createdAt").descending()
        );

        Page<Account> accounts = accountRepository.findAll(sortedPageable);

        Page<AccountDTO> dtoPage = accounts.map(this::toAccountDTO);

        return new ApiResponse<>(
                HttpStatus.OK.value(),
                "Accounts Retrieved",
                dtoPage
        );
    }

    @Override
    @Transactional
    public ApiResponse<InternalTransferResponse> transfer(
            InternalTransferRequest request,
            String correlationId) {

        log.info(
                "Processing internal transfer. reference={}, correlationId={}",
                request.getReference(),
                correlationId
        );

        if (request.getFromAccountNumber()
                .equals(request.getToAccountNumber())) {
            throw new BadRequestException(
                    "Source and destination accounts must be different"
            );
        }

        /*
         * Luôn khóa tài khoản theo cùng một thứ tự.
         *
         * Ví dụ:
         * - Request 1 chuyển A -> B
         * - Request 2 chuyển B -> A
         *
         * Nếu mỗi request khóa theo thứ tự khác nhau thì có nguy cơ deadlock.
         */
        String firstNumber =
                request.getFromAccountNumber()
                        .compareTo(request.getToAccountNumber()) < 0
                        ? request.getFromAccountNumber()
                        : request.getToAccountNumber();

        String secondNumber =
                firstNumber.equals(request.getFromAccountNumber())
                        ? request.getToAccountNumber()
                        : request.getFromAccountNumber();

        Account firstLocked =
                accountRepository.findByAccountNumberForUpdate(firstNumber)
                        .orElseThrow(() ->
                                new NotFoundException(
                                        "Account " + firstNumber + " not found"
                                ));

        Account secondLocked =
                accountRepository.findByAccountNumberForUpdate(secondNumber)
                        .orElseThrow(() ->
                                new NotFoundException(
                                        "Account " + secondNumber + " not found"
                                ));

        Account source =
                firstLocked.getAccountNumber()
                        .equals(request.getFromAccountNumber())
                        ? firstLocked
                        : secondLocked;

        Account destination =
                source == firstLocked
                        ? secondLocked
                        : firstLocked;

        Authentication authentication =
                SecurityContextHolder.getContext().getAuthentication();

        if (authentication == null
                || !authentication.isAuthenticated()) {
            throw new ForbiddenException(
                    "Authentication is required"
            );
        }

        if (!source.getUser().getEmail()
                .equalsIgnoreCase(authentication.getName())) {
            throw new ForbiddenException(
                    "You are not the owner of the source account"
            );
        }

        if (source.getAccountStatus() != AccountStatus.ACTIVE
                || destination.getAccountStatus() != AccountStatus.ACTIVE) {
            throw new BadRequestException(
                    "Both accounts must be ACTIVE"
            );
        }

        if (source.getCurrency() != destination.getCurrency()) {
            throw new BadRequestException(
                    "Accounts must use the same currency"
            );
        }

        if (source.getAvailableBalance()
                .compareTo(request.getAmount()) < 0) {
            throw new BadRequestException(
                    "Insufficient account balance"
            );
        }

        source.setBalance(
                source.getBalance().subtract(request.getAmount())
        );

        destination.setBalance(
                destination.getBalance().add(request.getAmount())
        );

        accountRepository.saveAll(
                List.of(source, destination)
        );

        InternalTransferResponse result =
                InternalTransferResponse.builder()
                        .debitAccount(toSnapshot(source))
                        .creditAccount(toSnapshot(destination))
                        .build();

        return new ApiResponse<>(
                HttpStatus.OK.value(),
                "Balances updated",
                result
        );
    }

    @Override
    @Transactional
    public ApiResponse<AccountBalanceSnapshot> deposit(
            InternalBalanceOperationRequest request,
            String correlationId) {

        log.info(
                "Processing internal deposit. reference={}, accountNumber={}, correlationId={}",
                request.getReference(),
                request.getAccountNumber(),
                correlationId
        );

        // Chống cộng tiền trùng nếu cùng reference được gửi lại
        var existingLog = operationLogRepository.findByReference(request.getReference());
        if (existingLog.isPresent()) {
            log.info("Duplicate deposit ignored. reference={}", request.getReference());
            Account existingAccount = accountRepository.findByAccountNumber(request.getAccountNumber())
                    .orElseThrow(() -> new NotFoundException("Account " + request.getAccountNumber() + " not found"));
            return new ApiResponse<>(HttpStatus.OK.value(), "Deposit already processed", toSnapshot(existingAccount));
        }

        // Khóa dòng tài khoản (FOR UPDATE) để tránh xung đột cập nhật số dư đồng thời
        Account account = accountRepository.findByAccountNumberForUpdate(request.getAccountNumber())
                .orElseThrow(() -> new NotFoundException("Account " + request.getAccountNumber() + " not found"));

        if (account.getAccountStatus() != AccountStatus.ACTIVE) {
            throw new BadRequestException("Account must be ACTIVE to deposit");
        }

        account.setBalance(account.getBalance().add(request.getAmount()));
        accountRepository.save(account);

        operationLogRepository.save(AccountOperationLog.builder()
                .reference(request.getReference())
                .accountNumber(account.getAccountNumber())
                .operationType("DEPOSIT")
                .amount(request.getAmount())
                .balanceAfter(account.getBalance())
                .createdAt(LocalDateTime.now())
                .build());

        return new ApiResponse<>(
                HttpStatus.OK.value(),
                "Deposit balance updated",
                toSnapshot(account)
        );
    }

    @Override
    @Transactional
    public ApiResponse<AccountBalanceSnapshot> withdraw(
            InternalBalanceOperationRequest request,
            String correlationId) {

        log.info(
                "Processing internal withdraw. reference={}, accountNumber={}, correlationId={}",
                request.getReference(),
                request.getAccountNumber(),
                correlationId
        );

        // Chống trừ tiền trùng nếu cùng reference được gửi lại
        var existingLog = operationLogRepository.findByReference(request.getReference());
        if (existingLog.isPresent()) {
            log.info("Duplicate withdraw ignored. reference={}", request.getReference());
            Account existingAccount = accountRepository.findByAccountNumber(request.getAccountNumber())
                    .orElseThrow(() -> new NotFoundException("Account " + request.getAccountNumber() + " not found"));
            return new ApiResponse<>(HttpStatus.OK.value(), "Withdrawal already processed", toSnapshot(existingAccount));
        }

        // Khóa dòng trước khi kiểm tra số dư để chặn 2 request rút tiền song song làm âm tài khoản
        Account account = accountRepository.findByAccountNumberForUpdate(request.getAccountNumber())
                .orElseThrow(() -> new NotFoundException("Account " + request.getAccountNumber() + " not found"));

        Authentication authentication = SecurityContextHolder.getContext().getAuthentication();
        if (authentication == null || !authentication.isAuthenticated()) {
            throw new ForbiddenException("Authentication is required");
        }

        if (!account.getUser().getEmail().equalsIgnoreCase(authentication.getName())) {
            throw new ForbiddenException("You are not the owner of the account");
        }

        if (account.getAccountStatus() != AccountStatus.ACTIVE) {
            throw new BadRequestException("Account must be ACTIVE to withdraw");
        }

        // Chỉ so sánh với availableBalance (đã trừ phần tiền đang bị Saga tạm giữ)
        if (account.getAvailableBalance().compareTo(request.getAmount()) < 0) {
            throw new BadRequestException("Insufficient available balance");
        }

        account.setBalance(account.getBalance().subtract(request.getAmount()));
        accountRepository.save(account);

        operationLogRepository.save(AccountOperationLog.builder()
                .reference(request.getReference())
                .accountNumber(account.getAccountNumber())
                .operationType("WITHDRAWAL")
                .amount(request.getAmount())
                .balanceAfter(account.getBalance())
                .createdAt(LocalDateTime.now())
                .build());

        return new ApiResponse<>(
                HttpStatus.OK.value(),
                "Withdrawal balance updated",
                toSnapshot(account)
        );
    }

    private AccountDTO toAccountDTO(Account account) {
        AccountDTO dto = modelMapper.map(account, AccountDTO.class);
        if (account.getUser() != null) {
            dto.setOwnerEmail(account.getUser().getEmail());
        }
        BigDecimal reserved = account.getReservedBalance() != null ? account.getReservedBalance() : BigDecimal.ZERO;
        dto.setReservedBalance(reserved);
        dto.setAvailableBalance(account.getAvailableBalance());
        return dto;
    }

    private AccountBalanceSnapshot toSnapshot(Account account) {
        return AccountBalanceSnapshot.builder()
                .accountNumber(account.getAccountNumber())
                .email(account.getUser().getEmail())
                .firstName(account.getUser().getFirstName())
                .currentBalance(account.getBalance())
                .build();
    }
}
