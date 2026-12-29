package com.transaction_service.cqrs.query;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.List;

@Getter
@Setter
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class AccountSummaryDTO {

    private String accountNumber;
    private BigDecimal totalCredit;
    private BigDecimal totalDebit;
    private BigDecimal netFlow;
    private long transactionCount;
    private BigDecimal lastBalance;
    private LocalDateTime lastUpdatedAt;
    private List<DailySummaryItem> dailySummaries;

    @Getter
    @Setter
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class DailySummaryItem {
        private LocalDate summaryDate;
        private BigDecimal totalCredit;
        private BigDecimal totalDebit;
        private long transactionCount;
        private BigDecimal lastBalance;
    }
}
