package com.fraud_limit_service.repository;

import com.fraud_limit_service.entity.AccountLimitPolicy;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.Optional;

public interface AccountLimitPolicyRepository extends JpaRepository<AccountLimitPolicy, Long> {

    Optional<AccountLimitPolicy> findByAccountNumber(String accountNumber);
}
