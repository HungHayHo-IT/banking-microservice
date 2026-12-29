package com.fraud_limit_service.repository;

import com.fraud_limit_service.entity.FraudCheckRecord;
import com.fraud_limit_service.enums.FraudDecision;
import org.springframework.data.jpa.repository.JpaRepository;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface FraudCheckRecordRepository extends JpaRepository<FraudCheckRecord, UUID> {

    Optional<FraudCheckRecord> findByTransactionReference(String transactionReference);

    // Đếm số giao dịch đã được duyệt trong khung thời gian gần nhất để kiểm tra luật velocity
    long countByAccountNumberAndDecisionAndCreatedAtAfter(
            String accountNumber,
            FraudDecision decision,
            LocalDateTime after
    );

    List<FraudCheckRecord> findTop50ByAccountNumberOrderByCreatedAtDesc(String accountNumber);
}
