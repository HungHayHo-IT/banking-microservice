package com.transaction_service.idempotency;

import org.springframework.data.jpa.repository.JpaRepository;

import java.util.Optional;

public interface IdempotencyRecordRepository extends JpaRepository<IdempotencyRecord, Long> {

    Optional<IdempotencyRecord> findByIdempotencyKeyAndEndpointAndOwnerEmail(
            String idempotencyKey,
            String endpoint,
            String ownerEmail
    );
}
