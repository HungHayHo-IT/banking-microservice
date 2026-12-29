package com.user_account_service_service.repository;

import com.user_account_service_service.entity.AccountHold;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.Optional;
import java.util.UUID;

public interface AccountHoldRepository extends JpaRepository<AccountHold, UUID> {

    Optional<AccountHold> findByTransactionReference(String transactionReference);
}
