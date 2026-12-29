package com.fraud_limit_service.kafka.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.time.Instant;
import java.util.UUID;

// Phản hồi Saga gửi về transaction-service qua topic banking.saga.transfer.reply.v1
@Getter
@Setter
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class TransferSagaReply {

    private UUID eventId;
    private UUID sagaId;
    private String transactionReference;
    // FRAUD_APPROVED, FRAUD_REJECTED, hoặc LIMIT_COMPENSATED
    private String replyType;
    private boolean success;
    private String reason;
    private String correlationId;
    private Instant occurredAt;
}
