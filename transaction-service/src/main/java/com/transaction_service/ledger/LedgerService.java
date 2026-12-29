package com.transaction_service.ledger;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.time.LocalDateTime;

@Service
@RequiredArgsConstructor
public class LedgerService {

    public static final String VAULT_ACCOUNT = "BANK_NOW_VAULT";

    private final LedgerEntryRepository ledgerEntryRepository;

    @Transactional
    public void recordTransferEntries(
            String reference,
            String fromAccount,
            BigDecimal fromBalanceAfter,
            String toAccount,
            BigDecimal toBalanceAfter,
            BigDecimal amount,
            String currency
    ) {
        saveEntryIfAbsent(reference, fromAccount, LedgerEntryType.DEBIT, amount, currency, fromBalanceAfter);
        saveEntryIfAbsent(reference, toAccount, LedgerEntryType.CREDIT, amount, currency, toBalanceAfter);
    }

    @Transactional
    public void recordDepositEntries(
            String reference,
            String toAccount,
            BigDecimal toBalanceAfter,
            BigDecimal amount,
            String currency
    ) {
        saveEntryIfAbsent(reference, VAULT_ACCOUNT, LedgerEntryType.DEBIT, amount, currency, null);
        saveEntryIfAbsent(reference, toAccount, LedgerEntryType.CREDIT, amount, currency, toBalanceAfter);
    }

    @Transactional
    public void recordWithdrawalEntries(
            String reference,
            String fromAccount,
            BigDecimal fromBalanceAfter,
            BigDecimal amount,
            String currency
    ) {
        saveEntryIfAbsent(reference, fromAccount, LedgerEntryType.DEBIT, amount, currency, fromBalanceAfter);
        saveEntryIfAbsent(reference, VAULT_ACCOUNT, LedgerEntryType.CREDIT, amount, currency, null);
    }

    private void saveEntryIfAbsent(
            String reference,
            String accountNumber,
            LedgerEntryType entryType,
            BigDecimal amount,
            String currency,
            BigDecimal balanceAfter
    ) {
        if (ledgerEntryRepository.existsByTransactionReferenceAndAccountNumberAndEntryType(
                reference, accountNumber, entryType)) {
            return;
        }

        ledgerEntryRepository.save(LedgerEntry.builder()
                .transactionReference(reference)
                .accountNumber(accountNumber)
                .entryType(entryType)
                .amount(amount)
                .currency(currency)
                .balanceAfter(balanceAfter)
                .createdAt(LocalDateTime.now())
                .build());
    }
}
