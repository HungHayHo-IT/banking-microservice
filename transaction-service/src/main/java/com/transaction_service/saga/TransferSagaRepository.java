package com.transaction_service.saga;

import org.springframework.data.jpa.repository.JpaRepository;

import java.time.LocalDateTime;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface TransferSagaRepository extends JpaRepository<TransferSaga, UUID> {

    Optional<TransferSaga> findByTransactionReference(String transactionReference);

    List<TransferSaga> findByStateInAndExpiresAtBefore(Collection<TransferSagaState> states, LocalDateTime cutoff);
}
