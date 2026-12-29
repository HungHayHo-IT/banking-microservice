package com.transaction_service.cqrs.query;

import jakarta.persistence.LockModeType;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.LocalDate;
import java.util.List;
import java.util.Optional;

public interface DailyAccountSummaryViewRepository extends JpaRepository<DailyAccountSummaryView, Long> {

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("SELECT d FROM DailyAccountSummaryView d WHERE d.accountNumber = :accountNumber AND d.summaryDate = :summaryDate")
    Optional<DailyAccountSummaryView> findByAccountNumberAndSummaryDateForUpdate(
            @Param("accountNumber") String accountNumber,
            @Param("summaryDate") LocalDate summaryDate
    );

    List<DailyAccountSummaryView> findByAccountNumberOrderBySummaryDateDesc(String accountNumber);
}
