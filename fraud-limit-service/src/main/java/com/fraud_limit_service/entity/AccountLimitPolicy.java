package com.fraud_limit_service.entity;

import jakarta.persistence.*;
import lombok.*;

import java.math.BigDecimal;
import java.time.LocalDateTime;

// Chính sách hạn mức và trạng thái danh sách đen riêng cho từng tài khoản.
// Nếu một tài khoản chưa có bản ghi ở bảng này, service sẽ dùng giá trị mặc định trong FraudDefaultProperties.
@Entity
@Table(name = "account_limit_policies")
@Getter
@Setter
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class AccountLimitPolicy {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "account_number", nullable = false, unique = true, length = 50)
    private String accountNumber;

    // Hạn mức tối đa cho một giao dịch đơn lẻ
    @Column(name = "per_transaction_limit", nullable = false, precision = 19, scale = 4)
    private BigDecimal perTransactionLimit;

    // Tổng hạn mức chuyển tiền tối đa trong một ngày
    @Column(name = "daily_limit", nullable = false, precision = 19, scale = 4)
    private BigDecimal dailyLimit;

    // Số giao dịch tối đa được duyệt trong khoảng thời gian windowMinutes (chống spam / bất thường)
    @Column(name = "max_tx_per_window", nullable = false)
    private int maxTxPerWindow;

    @Column(name = "window_minutes", nullable = false)
    private int windowMinutes;

    // Cờ danh sách đen để Admin bật/tắt nhanh khi cần chặn tài khoản hoặc demo luồng Saga Compensate
    @Column(name = "blacklisted", nullable = false)
    private boolean blacklisted;

    @Column(name = "blacklist_reason", length = 255)
    private String blacklistReason;

    @Column(name = "updated_at", nullable = false)
    private LocalDateTime updatedAt;
}
