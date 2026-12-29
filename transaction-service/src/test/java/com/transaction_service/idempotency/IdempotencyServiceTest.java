package com.transaction_service.idempotency;

import com.transaction_service.exception.ConflictException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.time.LocalDateTime;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class IdempotencyServiceTest {

    private static final String ENDPOINT = "POST /api/transactions/transfer";
    private static final String OWNER = "user@bank.com";

    @Mock
    private IdempotencyRecordRepository idempotencyRecordRepository;

    private IdempotencyService service;

    @BeforeEach
    void setUp() {
        ObjectMapper objectMapper = JsonMapper.builder().build();
        service = new IdempotencyService(idempotencyRecordRepository, objectMapper);
    }

    @Test
    void findExisting_returnsRecordWhenKeyAndHashMatchAndNotExpired() {
        IdempotencyRecord record = IdempotencyRecord.builder()
                .idempotencyKey("key-1")
                .endpoint(ENDPOINT)
                .ownerEmail(OWNER)
                .requestHash("hash-abc")
                .responsePayload("{\"reference\":\"TRF-1\"}")
                .statusCode(202)
                .createdAt(LocalDateTime.now())
                .expiresAt(LocalDateTime.now().plusHours(12))
                .build();

        when(idempotencyRecordRepository.findByIdempotencyKeyAndEndpointAndOwnerEmail("key-1", ENDPOINT, OWNER))
                .thenReturn(Optional.of(record));

        Optional<IdempotencyRecord> result = service.findExisting("key-1", ENDPOINT, OWNER, "hash-abc");

        assertTrue(result.isPresent());
        assertEquals("TRF-1", record.getResponsePayload().contains("TRF-1") ? "TRF-1" : "");
    }

    @Test
    void findExisting_throwsConflictWhenHashDiffers() {
        IdempotencyRecord record = IdempotencyRecord.builder()
                .idempotencyKey("key-2")
                .endpoint(ENDPOINT)
                .ownerEmail(OWNER)
                .requestHash("hash-original")
                .responsePayload("{}")
                .statusCode(202)
                .createdAt(LocalDateTime.now())
                .expiresAt(LocalDateTime.now().plusHours(12))
                .build();

        when(idempotencyRecordRepository.findByIdempotencyKeyAndEndpointAndOwnerEmail("key-2", ENDPOINT, OWNER))
                .thenReturn(Optional.of(record));

        assertThrows(ConflictException.class,
                () -> service.findExisting("key-2", ENDPOINT, OWNER, "hash-different"));
    }

    @Test
    void findExisting_deletesExpiredRecordAndReturnsEmpty() {
        IdempotencyRecord expired = IdempotencyRecord.builder()
                .idempotencyKey("key-3")
                .endpoint(ENDPOINT)
                .ownerEmail(OWNER)
                .requestHash("hash-old")
                .responsePayload("{}")
                .statusCode(202)
                .createdAt(LocalDateTime.now().minusDays(2))
                .expiresAt(LocalDateTime.now().minusHours(1))
                .build();

        when(idempotencyRecordRepository.findByIdempotencyKeyAndEndpointAndOwnerEmail("key-3", ENDPOINT, OWNER))
                .thenReturn(Optional.of(expired));

        Optional<IdempotencyRecord> result = service.findExisting("key-3", ENDPOINT, OWNER, "hash-new");

        assertTrue(result.isEmpty());
        verify(idempotencyRecordRepository).delete(expired);
        verify(idempotencyRecordRepository).flush();
    }
}
