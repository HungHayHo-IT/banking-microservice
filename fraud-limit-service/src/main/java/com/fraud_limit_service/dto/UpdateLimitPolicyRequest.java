package com.fraud_limit_service.dto;

import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.math.BigDecimal;

@Getter
@Setter
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class UpdateLimitPolicyRequest {

    @NotNull(message = "perTransactionLimit is required")
    @Positive(message = "perTransactionLimit must be positive")
    private BigDecimal perTransactionLimit;

    @NotNull(message = "dailyLimit is required")
    @Positive(message = "dailyLimit must be positive")
    private BigDecimal dailyLimit;

    @Positive(message = "maxTxPerWindow must be positive")
    private int maxTxPerWindow;

    @Positive(message = "windowMinutes must be positive")
    private int windowMinutes;
}
