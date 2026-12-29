package com.user_account_service_service.kafka.dto;

import com.user_account_service_service.dto.AccountBalanceSnapshot;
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
