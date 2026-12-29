package com.fraud_limit_service.entity;

import com.fraud_limit_service.enums.FraudDecision;
import jakarta.persistence.*;
import lombok.*;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.UUID;

// Lưu kết quả kiểm tra gian lận/hạn mức cho từng giao dịch.
// Cột transaction_reference đặt unique để đảm bảo idempotent khi Kafka gửi lại lệnh VALIDATE hoặc COMPENSATE.
@Entity
@Table(
        name = "fraud_check_records",
        indexes = {
                @Index(name = "idx_fraud_check_account_created", columnList = "account_number, created_at")
        }
)
@Getter
@Setter
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class FraudCheckRecord {

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    private UUID id;

    @Column(name = "transaction_reference", nullable = false, unique = true, length = 100)
    private String transactionReference;

    @Column(name = "account_number", nullable = false, length = 50)
    private String accountNumber;

    @Column(name = "amount", nullable = false, precision = 19, scale = 4)
    private BigDecimal amount;

    // Lưu ngày đã trừ hạn mức để bước Compensate hoàn đúng về ngày đó (kể cả khi qua 0h đêm)
    @Column(name = "usage_date", nullable = false)
    private LocalDate usageDate;

    @Enumerated(EnumType.STRING)
    @Column(name = "decision", nullable = false, length = 20)
    private FraudDecision decision;

    @Column(name = "reason", length = 255)
    private String reason;

    @Column(name = "created_at", nullable = false)
    private LocalDateTime createdAt;

    @Column(name = "updated_at", nullable = false)
    private LocalDateTime updatedAt;
}
