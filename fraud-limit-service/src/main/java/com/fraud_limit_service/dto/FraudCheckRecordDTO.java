package com.fraud_limit_service.dto;

import com.fraud_limit_service.enums.FraudDecision;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.UUID;

@Getter
@Setter
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class FraudCheckRecordDTO {

    private UUID id;
    private String transactionReference;
    private String accountNumber;
    private BigDecimal amount;
    private LocalDate usageDate;
    private FraudDecision decision;
    private String reason;
    private LocalDateTime createdAt;
    private LocalDateTime updatedAt;
}
