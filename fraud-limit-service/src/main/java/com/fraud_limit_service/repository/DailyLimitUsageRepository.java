package com.fraud_limit_service.repository;

import com.fraud_limit_service.entity.DailyLimitUsage;
import jakarta.persistence.LockModeType;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.LocalDate;
import java.util.Optional;

public interface DailyLimitUsageRepository extends JpaRepository<DailyLimitUsage, Long> {

    Optional<DailyLimitUsage> findByAccountNumberAndUsageDate(String accountNumber, LocalDate usageDate);

    // Khóa ghi (PESSIMISTIC_WRITE / SELECT ... FOR UPDATE) khi cộng hoặc hoàn hạn mức ngày
    // để chặn 2 giao dịch song song vượt hạn mức ngày
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("""
            SELECT d
            FROM DailyLimitUsage d
            WHERE d.accountNumber = :accountNumber AND d.usageDate = :usageDate
            """)
    Optional<DailyLimitUsage> findByAccountNumberAndUsageDateForUpdate(
            @Param("accountNumber") String accountNumber,
            @Param("usageDate") LocalDate usageDate
    );
}
