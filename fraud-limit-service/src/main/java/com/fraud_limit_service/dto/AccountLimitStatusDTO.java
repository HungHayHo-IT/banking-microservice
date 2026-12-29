package com.fraud_limit_service.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.math.BigDecimal;
import java.time.LocalDate;

// Tổng hợp chính sách hạn mức hiệu lực và mức sử dụng thực tế trong ngày của một tài khoản
@Getter
@Setter
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class AccountLimitStatusDTO {

    private String accountNumber;
    private BigDecimal perTransactionLimit;
    private BigDecimal dailyLimit;
    private int maxTxPerWindow;
    private int windowMinutes;
    private boolean blacklisted;
    private String blacklistReason;
    private LocalDate usageDate;
    private BigDecimal usedToday;
    private BigDecimal remainingDailyLimit;
    private int todayTxCount;
}
