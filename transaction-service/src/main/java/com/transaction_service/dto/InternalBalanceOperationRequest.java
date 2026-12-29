package com.transaction_service.dto;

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
public class InternalBalanceOperationRequest {

    private String reference;
    private String accountNumber;
    private BigDecimal amount;
    private String description;
}
