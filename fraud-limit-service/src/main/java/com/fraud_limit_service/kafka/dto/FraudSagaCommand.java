package com.fraud_limit_service.kafka.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

// Lệnh Saga gửi từ transaction-service tới fraud-limit-service qua topic banking.saga.fraud.command.v1
@Getter
@Setter
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class FraudSagaCommand {

    private UUID eventId;
    // VALIDATE_FRAUD_LIMIT hoặc COMPENSATE_DAILY_LIMIT
    private String commandType;
    private UUID sagaId;
    private String transactionReference;
    private String fromAccountNumber;
    private String toAccountNumber;
    private BigDecimal amount;
    private String currency;
    private String reason;
    private String correlationId;
    private Instant occurredAt;
}
