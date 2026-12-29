package com.transaction_service.ledger;

import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;

public interface LedgerEntryRepository extends JpaRepository<LedgerEntry, Long> {

    boolean existsByTransactionReferenceAndAccountNumberAndEntryType(
            String transactionReference,
            String accountNumber,
            LedgerEntryType entryType
    );

    List<LedgerEntry> findByTransactionReferenceOrderByIdAsc(String transactionReference);
}
