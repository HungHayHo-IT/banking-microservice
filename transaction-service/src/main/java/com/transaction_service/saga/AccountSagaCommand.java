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
public class AccountSagaCommand {

    public static final String CMD_RESERVE_FUNDS = "RESERVE_FUNDS";
    public static final String CMD_SETTLE_TRANSFER = "SETTLE_TRANSFER";
    public static final String CMD_RELEASE_FUNDS = "RELEASE_FUNDS";

    private UUID eventId;
    private String commandType;
    private UUID sagaId;
    private String transactionReference;
    private String fromAccountNumber;
    private String toAccountNumber;
    private BigDecimal amount;
    private String currency;
    private String correlationId;
    private Instant occurredAt;
}
