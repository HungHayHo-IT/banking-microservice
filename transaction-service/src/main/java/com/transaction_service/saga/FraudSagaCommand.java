package com.transaction_service.saga;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

@Getter
@Setter
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class FraudSagaCommand {

    public static final String CMD_VALIDATE_FRAUD_LIMIT = "VALIDATE_FRAUD_LIMIT";
    public static final String CMD_COMPENSATE_DAILY_LIMIT = "COMPENSATE_DAILY_LIMIT";

    private UUID eventId;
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
