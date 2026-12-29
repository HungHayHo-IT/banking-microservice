package com.user_account_service_service.entity;

import jakarta.persistence.*;
import lombok.*;

import java.math.BigDecimal;
import java.time.LocalDateTime;

// Nhật ký các lệnh nạp/rút đồng bộ nội bộ.
// Cột reference đặt unique để chống cộng/trừ tiền 2 lần khi Feign/client gửi lại cùng một mã giao dịch.
@Entity
@Table(name = "account_operation_logs")
@Getter
@Setter
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class AccountOperationLog {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "reference", nullable = false, unique = true, length = 100)
    private String reference;

    @Column(name = "account_number", nullable = false, length = 50)
    private String accountNumber;

    @Column(name = "operation_type", nullable = false, length = 30)
    private String operationType;

    @Column(name = "amount", nullable = false, precision = 19, scale = 4)
    private BigDecimal amount;

    @Column(name = "balance_after", nullable = false, precision = 19, scale = 4)
    private BigDecimal balanceAfter;

    @Column(name = "created_at", nullable = false)
    private LocalDateTime createdAt;
}
