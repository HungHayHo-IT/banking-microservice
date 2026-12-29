package com.fraud_limit_service.entity;

import jakarta.persistence.*;
import lombok.*;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;

// Theo dõi tổng số tiền và số lượt giao dịch đã dùng trong ngày của từng tài khoản.
// Cặp (account_number, usage_date) đặt unique và được khóa FOR UPDATE khi cộng/hoàn hạn mức để tránh race condition.
@Entity
@Table(
        name = "daily_limit_usage",
        uniqueConstraints = {
                @UniqueConstraint(
                        name = "uk_daily_limit_account_date",
                        columnNames = {"account_number", "usage_date"}
                )
        }
)
@Getter
@Setter
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class DailyLimitUsage {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "account_number", nullable = false, length = 50)
    private String accountNumber;

    @Column(name = "usage_date", nullable = false)
    private LocalDate usageDate;

    @Column(name = "used_amount", nullable = false, precision = 19, scale = 4)
    private BigDecimal usedAmount;

    @Column(name = "tx_count", nullable = false)
    private int txCount;

    @Column(name = "updated_at", nullable = false)
    private LocalDateTime updatedAt;
}
