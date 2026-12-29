package com.transaction_service.cqrs.query;

import com.transaction_service.dto.AccountDTO;
import com.transaction_service.dto.ApiResponse;
import com.transaction_service.exception.BadRequestException;
import com.transaction_service.exception.ForbiddenException;
import com.transaction_service.feign.AccountFeignClient;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.core.context.SecurityContextHolder;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class StatementQueryServiceTest {

    @Mock
    private AccountStatementViewRepository accountStatementViewRepository;

    @Mock
    private DailyAccountSummaryViewRepository dailyAccountSummaryViewRepository;

    @Mock
    private AccountFeignClient accountFeignClient;

    @Mock
    private StringRedisTemplate stringRedisTemplate;

    @Mock
    private ValueOperations<String, String> valueOperations;

    private ObjectMapper objectMapper;
    private StatementQueryService service;

    @BeforeEach
    void setUp() {
        objectMapper = JsonMapper.builder().build();
        service = new StatementQueryService(
                accountStatementViewRepository,
                dailyAccountSummaryViewRepository,
                accountFeignClient,
                stringRedisTemplate,
                objectMapper
        );
    }

    @AfterEach
    void tearDown() {
        SecurityContextHolder.clearContext();
    }

    @Test
    void getAccountSummary_cacheHitReturnsCachedValueWithoutQueryingDb() {
        setAuth("admin@bank.com", "ADMIN");
        AccountSummaryDTO cached = AccountSummaryDTO.builder()
                .accountNumber("1111")
                .totalCredit(new BigDecimal("500000"))
                .totalDebit(new BigDecimal("100000"))
                .netFlow(new BigDecimal("400000"))
                .transactionCount(3L)
                .lastBalance(new BigDecimal("400000"))
                .dailySummaries(List.of(AccountSummaryDTO.DailySummaryItem.builder()
                        .summaryDate(LocalDate.of(2026, 12, 29))
                        .totalCredit(new BigDecimal("500000"))
                        .totalDebit(new BigDecimal("100000"))
                        .transactionCount(3L)
                        .lastBalance(new BigDecimal("400000"))
                        .build()))
                .build();

        when(stringRedisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get("statement:summary:1111")).thenReturn(objectMapper.writeValueAsString(cached));

        AccountSummaryDTO result = service.getAccountSummary("1111", "corr-1");

        assertEquals("1111", result.getAccountNumber());
        assertEquals(new BigDecimal("500000"), result.getTotalCredit());
        assertEquals(new BigDecimal("400000"), result.getNetFlow());
        assertEquals(3L, result.getTransactionCount());
        assertEquals(1, result.getDailySummaries().size());
        verifyNoInteractions(dailyAccountSummaryViewRepository);
        verifyNoInteractions(accountFeignClient);
    }

    @Test
    void getAccountSummary_cacheMissAggregatesDbAndCachesFor60Seconds() {
        setAuth("owner@bank.com", "USER");
        when(accountFeignClient.getAccountByNumber("1111", "corr-2"))
                .thenReturn(new ApiResponse<>(200, "OK", AccountDTO.builder()
                        .accountNumber("1111")
                        .ownerEmail("owner@bank.com")
                        .build()));

        LocalDateTime newer = LocalDateTime.of(2026, 12, 29, 10, 0);
        LocalDateTime older = LocalDateTime.of(2026, 12, 28, 9, 0);

        DailyAccountSummaryView day2 = DailyAccountSummaryView.builder()
                .accountNumber("1111")
                .summaryDate(LocalDate.of(2026, 12, 29))
                .totalCredit(new BigDecimal("200000"))
                .totalDebit(new BigDecimal("50000"))
                .transactionCount(2L)
                .lastBalance(new BigDecimal("350000"))
                .updatedAt(newer)
                .build();
        DailyAccountSummaryView day1 = DailyAccountSummaryView.builder()
                .accountNumber("1111")
                .summaryDate(LocalDate.of(2026, 12, 28))
                .totalCredit(new BigDecimal("300000"))
                .totalDebit(new BigDecimal("100000"))
                .transactionCount(3L)
                .lastBalance(new BigDecimal("200000"))
                .updatedAt(older)
                .build();

        when(stringRedisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get("statement:summary:1111")).thenReturn(null);
        when(dailyAccountSummaryViewRepository.findByAccountNumberOrderBySummaryDateDesc("1111"))
                .thenReturn(List.of(day2, day1));

        AccountSummaryDTO result = service.getAccountSummary("1111", "corr-2");

        assertEquals(new BigDecimal("500000"), result.getTotalCredit());
        assertEquals(new BigDecimal("150000"), result.getTotalDebit());
        assertEquals(new BigDecimal("350000"), result.getNetFlow());
        assertEquals(5L, result.getTransactionCount());
        assertEquals(new BigDecimal("350000"), result.getLastBalance());
        assertEquals(newer, result.getLastUpdatedAt());
        assertEquals(2, result.getDailySummaries().size());

        verify(valueOperations).set(eq("statement:summary:1111"), anyString(), eq(Duration.ofSeconds(60)));
    }

    @Test
    void getAccountSummary_fallsBackToDbWhenRedisThrows() {
        setAuth("admin@bank.com", "ADMIN");
        when(stringRedisTemplate.opsForValue()).thenThrow(new RuntimeException("redis unavailable"));
        when(dailyAccountSummaryViewRepository.findByAccountNumberOrderBySummaryDateDesc("1111"))
                .thenReturn(List.of());

        AccountSummaryDTO result = service.getAccountSummary("1111", "corr-3");

        assertEquals("1111", result.getAccountNumber());
        assertEquals(BigDecimal.ZERO, result.getTotalCredit());
        assertEquals(BigDecimal.ZERO, result.getTotalDebit());
        assertEquals(BigDecimal.ZERO, result.getNetFlow());
        assertEquals(0L, result.getTransactionCount());
    }

    @Test
    void getAccountSummary_nonOwnerThrowsForbidden() {
        setAuth("stranger@bank.com", "USER");
        when(accountFeignClient.getAccountByNumber("1111", "corr-4"))
                .thenReturn(new ApiResponse<>(200, "OK", AccountDTO.builder()
                        .accountNumber("1111")
                        .ownerEmail("owner@bank.com")
                        .build()));

        assertThrows(ForbiddenException.class, () -> service.getAccountSummary("1111", "corr-4"));
        verifyNoInteractions(dailyAccountSummaryViewRepository);
        verifyNoInteractions(stringRedisTemplate);
    }

    @Test
    void getStatements_throwsBadRequestWhenFromIsAfterTo() {
        setAuth("admin@bank.com", "ADMIN");
        LocalDateTime from = LocalDateTime.of(2026, 12, 30, 0, 0);
        LocalDateTime to = LocalDateTime.of(2026, 12, 29, 0, 0);

        assertThrows(BadRequestException.class, () -> service.getStatements(
                "1111", from, to, null, null, PageRequest.of(0, 20), "corr-5"
        ));
        verifyNoInteractions(accountStatementViewRepository);
    }

    private void setAuth(String email, String authority) {
        UsernamePasswordAuthenticationToken auth = new UsernamePasswordAuthenticationToken(
                email,
                null,
                List.of(new SimpleGrantedAuthority(authority))
        );
        SecurityContextHolder.getContext().setAuthentication(auth);
    }
}
