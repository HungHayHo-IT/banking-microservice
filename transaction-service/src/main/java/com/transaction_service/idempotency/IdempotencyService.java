package com.transaction_service.idempotency;

import com.transaction_service.exception.BadRequestException;
import com.transaction_service.exception.ConflictException;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.LocalDateTime;
import java.util.HexFormat;
import java.util.Optional;

@Service
@RequiredArgsConstructor
public class IdempotencyService {

    private static final int MAX_KEY_LENGTH = 128;
    private static final long TTL_HOURS = 24L;

    private final IdempotencyRecordRepository idempotencyRecordRepository;
    private final ObjectMapper objectMapper;

    public String computeRequestHash(Object request) {
        String json = objectMapper.writeValueAsString(request);
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(json.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(hash);
        } catch (NoSuchAlgorithmException exception) {
            throw new IllegalStateException("SHA-256 algorithm not available", exception);
        }
    }

    @Transactional
    public Optional<IdempotencyRecord> findExisting(
            String idempotencyKey,
            String endpoint,
            String ownerEmail,
            String requestHash
    ) {
        if (idempotencyKey == null || idempotencyKey.isBlank()) {
            return Optional.empty();
        }

        String trimmedKey = idempotencyKey.trim();
        if (trimmedKey.length() > MAX_KEY_LENGTH) {
            throw new BadRequestException("Idempotency-Key must not exceed " + MAX_KEY_LENGTH + " characters");
        }

        Optional<IdempotencyRecord> existingOpt = idempotencyRecordRepository
                .findByIdempotencyKeyAndEndpointAndOwnerEmail(trimmedKey, endpoint, ownerEmail);

        if (existingOpt.isEmpty()) {
            return Optional.empty();
        }

        IdempotencyRecord existing = existingOpt.get();
        if (existing.getExpiresAt().isAfter(LocalDateTime.now())) {
            if (!requestHash.equals(existing.getRequestHash())) {
                throw new ConflictException("Idempotency-Key already used with a different request payload");
            }
            return Optional.of(existing);
        }

        // Flush deletion so a subsequent save in the same transaction does not hit the unique constraint
        idempotencyRecordRepository.delete(existing);
        idempotencyRecordRepository.flush();
        return Optional.empty();
    }

    @Transactional
    public void saveRecord(
            String idempotencyKey,
            String endpoint,
            String ownerEmail,
            String requestHash,
            String transactionReference,
            int statusCode,
            Object responseBody
    ) {
        if (idempotencyKey == null || idempotencyKey.isBlank()) {
            return;
        }

        String trimmedKey = idempotencyKey.trim();
        String responsePayload = objectMapper.writeValueAsString(responseBody);
        LocalDateTime now = LocalDateTime.now();

        IdempotencyRecord record = IdempotencyRecord.builder()
                .idempotencyKey(trimmedKey)
                .endpoint(endpoint)
                .ownerEmail(ownerEmail)
                .requestHash(requestHash)
                .transactionReference(transactionReference)
                .statusCode(statusCode)
                .responsePayload(responsePayload)
                .createdAt(now)
                .expiresAt(now.plusHours(TTL_HOURS))
                .build();

        idempotencyRecordRepository.save(record);
    }

    public <T> T deserializeResponse(IdempotencyRecord record, Class<T> clazz) {
        return objectMapper.readValue(record.getResponsePayload(), clazz);
    }
}
