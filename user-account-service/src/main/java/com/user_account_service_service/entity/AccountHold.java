package com.user_account_service_service.entity;

import com.user_account_service_service.enums.AccountHoldStatus;
import jakarta.persistence.*;
import lombok.*;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.UUID;

// Lưu khoản tiền tạm giữ cho từng giao dịch Saga.
// Cột transaction_reference đặt unique để lệnh Reserve/Settle/Release chạy lặp lại vẫn an toàn (idempotent).
@Entity
@Table(
        name = "account_holds",
        indexes = {
                @Index(name = "idx_account_holds_account", columnList = "account_number")
        }
)
@Getter
@Setter
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class AccountHold {

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    private UUID id;

    @Column(name = "transaction_reference", nullable = false, unique = true, length = 100)
    private String transactionReference;

    @Column(name = "account_number", nullable = false, length = 50)
    private String accountNumber;

    @Column(name = "amount", nullable = false, precision = 19, scale = 4)
    private BigDecimal amount;

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false, length = 20)
    private AccountHoldStatus status;

    @Column(name = "created_at", nullable = false)
    private LocalDateTime createdAt;

    @Column(name = "updated_at", nullable = false)
    private LocalDateTime updatedAt;
}
