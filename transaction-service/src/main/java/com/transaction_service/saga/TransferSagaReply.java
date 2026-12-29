package com.transaction_service.saga;

import com.transaction_service.dto.AccountBalanceSnapshot;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.time.Instant;
import java.util.UUID;

@Getter
@Setter
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class TransferSagaReply {

    public static final String REPLY_FUNDS_RESERVED = "FUNDS_RESERVED";
    public static final String REPLY_FUNDS_RESERVE_FAILED = "FUNDS_RESERVE_FAILED";
    public static final String REPLY_FRAUD_APPROVED = "FRAUD_APPROVED";
    public static final String REPLY_FRAUD_REJECTED = "FRAUD_REJECTED";
    public static final String REPLY_TRANSFER_SETTLED = "TRANSFER_SETTLED";
    public static final String REPLY_TRANSFER_SETTLE_FAILED = "TRANSFER_SETTLE_FAILED";
    public static final String REPLY_FUNDS_RELEASED = "FUNDS_RELEASED";
    public static final String REPLY_LIMIT_COMPENSATED = "LIMIT_COMPENSATED";

    private UUID eventId;
    private UUID sagaId;
    private String transactionReference;
    private String replyType;
    private boolean success;
    private String reason;
    private UUID holdId;
    private AccountBalanceSnapshot debitAccount;
    private AccountBalanceSnapshot creditAccount;
    private String correlationId;
    private Instant occurredAt;
}
