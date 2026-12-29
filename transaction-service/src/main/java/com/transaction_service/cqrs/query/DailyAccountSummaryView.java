package com.transaction_service.cqrs.query;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.UniqueConstraint;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;

@Entity
@Table(
        name = "daily_account_summary_view",
        uniqueConstraints = {
                @UniqueConstraint(
                        name = "uk_daily_summary_account_date",
                        columnNames = {"account_number", "summary_date"}
                )
        }
)
@Getter
@Setter
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class DailyAccountSummaryView {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "account_number", nullable = false, length = 50)
    private String accountNumber;

    @Column(name = "summary_date", nullable = false)
    private LocalDate summaryDate;

    @Builder.Default
    @Column(name = "total_credit", nullable = false, precision = 19, scale = 2)
    private BigDecimal totalCredit = BigDecimal.ZERO;

    @Builder.Default
    @Column(name = "total_debit", nullable = false, precision = 19, scale = 2)
    private BigDecimal totalDebit = BigDecimal.ZERO;

    @Builder.Default
    @Column(name = "transaction_count", nullable = false)
    private long transactionCount = 0L;

    @Column(name = "last_balance", precision = 19, scale = 2)
    private BigDecimal lastBalance;

    @Column(name = "updated_at", nullable = false)
    private LocalDateTime updatedAt;
}
