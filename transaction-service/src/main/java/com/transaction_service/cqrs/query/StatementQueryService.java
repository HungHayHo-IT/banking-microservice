package com.transaction_service.cqrs.query;

import com.transaction_service.dto.AccountDTO;
import com.transaction_service.dto.ApiResponse;
import com.transaction_service.enums.TransactionDirection;
import com.transaction_service.enums.TransactionType;
import com.transaction_service.exception.BadRequestException;
import com.transaction_service.exception.ForbiddenException;
import com.transaction_service.exception.NotFoundException;
import com.transaction_service.exception.ServiceUnavailableException;
import com.transaction_service.feign.AccountFeignClient;
import feign.FeignException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.ObjectMapper;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;

@Service
@RequiredArgsConstructor
@Slf4j
public class StatementQueryService {

    private static final Duration SUMMARY_CACHE_TTL = Duration.ofSeconds(60);

    private final AccountStatementViewRepository accountStatementViewRepository;
    private final DailyAccountSummaryViewRepository dailyAccountSummaryViewRepository;
    private final AccountFeignClient accountFeignClient;
    private final StringRedisTemplate stringRedisTemplate;
    private final ObjectMapper objectMapper;

    @Transactional(readOnly = true)
    public Page<AccountStatementView> getStatements(
            String accountNumber,
            LocalDateTime from,
            LocalDateTime to,
            TransactionDirection direction,
            TransactionType type,
            Pageable pageable,
            String correlationId
    ) {
        if (from != null && to != null && from.isAfter(to)) {
            throw new BadRequestException("from must not be after to");
        }
        if (pageable.getPageSize() > 100) {
            throw new BadRequestException("size must be <= 100");
        }

        authorizeAccountAccess(accountNumber, correlationId);
        return accountStatementViewRepository.searchStatements(
                accountNumber, from, to, direction, type, pageable
        );
    }

    @Transactional(readOnly = true)
    public AccountSummaryDTO getAccountSummary(String accountNumber, String correlationId) {
        authorizeAccountAccess(accountNumber, correlationId);

        String cacheKey = StatementProjectionConsumer.SUMMARY_CACHE_KEY_PREFIX + accountNumber;
        try {
            String cached = stringRedisTemplate.opsForValue().get(cacheKey);
            if (cached != null && !cached.isBlank()) {
                return objectMapper.readValue(cached, AccountSummaryDTO.class);
            }
        } catch (RuntimeException ex) {
            log.warn("Failed to read summary from Redis cache. key={}, error={}", cacheKey, ex.getMessage());
        }

        List<DailyAccountSummaryView> rows =
                dailyAccountSummaryViewRepository.findByAccountNumberOrderBySummaryDateDesc(accountNumber);

        BigDecimal totalCredit = BigDecimal.ZERO;
        BigDecimal totalDebit = BigDecimal.ZERO;
        long transactionCount = 0L;
        BigDecimal lastBalance = null;
        LocalDateTime lastUpdatedAt = null;

        for (DailyAccountSummaryView row : rows) {
            totalCredit = totalCredit.add(row.getTotalCredit());
            totalDebit = totalDebit.add(row.getTotalDebit());
            transactionCount += row.getTransactionCount();
            if (lastBalance == null && row.getLastBalance() != null) {
                lastBalance = row.getLastBalance();
            }
            if (row.getUpdatedAt() != null && (lastUpdatedAt == null || row.getUpdatedAt().isAfter(lastUpdatedAt))) {
                lastUpdatedAt = row.getUpdatedAt();
            }
        }

        List<AccountSummaryDTO.DailySummaryItem> dailyItems = rows.stream()
                .map(row -> AccountSummaryDTO.DailySummaryItem.builder()
                        .summaryDate(row.getSummaryDate())
                        .totalCredit(row.getTotalCredit())
                        .totalDebit(row.getTotalDebit())
                        .transactionCount(row.getTransactionCount())
                        .lastBalance(row.getLastBalance())
                        .build())
                .toList();

        AccountSummaryDTO summary = AccountSummaryDTO.builder()
                .accountNumber(accountNumber)
                .totalCredit(totalCredit)
                .totalDebit(totalDebit)
                .netFlow(totalCredit.subtract(totalDebit))
                .transactionCount(transactionCount)
                .lastBalance(lastBalance)
                .lastUpdatedAt(lastUpdatedAt)
                .dailySummaries(dailyItems)
                .build();

        try {
            String json = objectMapper.writeValueAsString(summary);
            stringRedisTemplate.opsForValue().set(cacheKey, json, SUMMARY_CACHE_TTL);
        } catch (RuntimeException ex) {
            log.warn("Failed to write summary to Redis cache. key={}, error={}", cacheKey, ex.getMessage());
        }

        return summary;
    }

    private void authorizeAccountAccess(String accountNumber, String correlationId) {
        Authentication authentication = SecurityContextHolder.getContext().getAuthentication();
        if (authentication == null || !authentication.isAuthenticated()) {
            throw new ForbiddenException("Authentication is required");
        }

        boolean isAdmin = authentication.getAuthorities().stream()
                .anyMatch(a -> "ADMIN".equals(a.getAuthority()) || "ROLE_ADMIN".equals(a.getAuthority()));
        if (isAdmin) {
            return;
        }

        String resolvedCorrelationId = (correlationId == null || correlationId.isBlank())
                ? UUID.randomUUID().toString()
                : correlationId;

        ApiResponse<AccountDTO> response;
        try {
            response = accountFeignClient.getAccountByNumber(accountNumber, resolvedCorrelationId);
        } catch (FeignException.NotFound ex) {
            throw new NotFoundException("Account " + accountNumber + " not found");
        } catch (FeignException.Forbidden ex) {
            throw new ForbiddenException("You are not allowed to access account " + accountNumber);
        } catch (FeignException ex) {
            log.error("Failed to fetch account for authorization. accountNumber={}, status={}",
                    accountNumber, ex.status(), ex);
            throw new ServiceUnavailableException("User Account Service is unavailable");
        }

        if (response == null || response.data() == null) {
            throw new NotFoundException("Account " + accountNumber + " not found");
        }

        String ownerEmail = response.data().getOwnerEmail();
        if (ownerEmail == null || !ownerEmail.equalsIgnoreCase(authentication.getName())) {
            throw new ForbiddenException("You are not the owner of account " + accountNumber);
        }
    }
}
