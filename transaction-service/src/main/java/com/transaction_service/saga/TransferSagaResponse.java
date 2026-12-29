package com.transaction_service.saga;

import com.transaction_service.enums.TransactionStatus;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.UUID;

@Getter
@Setter
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class TransferSagaResponse {

    private UUID sagaId;
    private String reference;
    private String fromAccountNumber;
    private String toAccountNumber;
    private BigDecimal amount;
    private String currency;
    private TransactionStatus status;
    private TransferSagaState sagaState;
    private String failureReason;
    private LocalDateTime createdAt;
    private LocalDateTime updatedAt;
}
