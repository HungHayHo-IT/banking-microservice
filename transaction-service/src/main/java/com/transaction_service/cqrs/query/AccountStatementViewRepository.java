package com.transaction_service.cqrs.query;

import com.transaction_service.enums.TransactionDirection;
import com.transaction_service.enums.TransactionType;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.LocalDateTime;

public interface AccountStatementViewRepository extends JpaRepository<AccountStatementView, Long> {

    boolean existsByTransactionReferenceAndAccountNumberAndDirection(
            String transactionReference,
            String accountNumber,
            TransactionDirection direction
    );

    @Query("""
            SELECT s FROM AccountStatementView s
            WHERE s.accountNumber = :accountNumber
              AND (:from IS NULL OR s.occurredAt >= :from)
              AND (:to IS NULL OR s.occurredAt <= :to)
              AND (:direction IS NULL OR s.direction = :direction)
              AND (:type IS NULL OR s.transactionType = :type)
            """)
    Page<AccountStatementView> searchStatements(
            @Param("accountNumber") String accountNumber,
            @Param("from") LocalDateTime from,
            @Param("to") LocalDateTime to,
            @Param("direction") TransactionDirection direction,
            @Param("type") TransactionType type,
            Pageable pageable
    );
}
