package com.user_account_service_service.repository;

import com.user_account_service_service.entity.AccountOperationLog;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.Optional;

public interface AccountOperationLogRepository extends JpaRepository<AccountOperationLog, Long> {

    Optional<AccountOperationLog> findByReference(String reference);
}
