package com.fraud_limit_service.service;

import com.fraud_limit_service.dto.AccountLimitStatusDTO;
import com.fraud_limit_service.dto.ApiResponse;
import com.fraud_limit_service.dto.FraudCheckRecordDTO;
import com.fraud_limit_service.dto.UpdateLimitPolicyRequest;
import com.fraud_limit_service.kafka.dto.FraudSagaCommand;

import java.util.List;

public interface FraudLimitService {

    void handleSagaCommand(FraudSagaCommand command, String consumerGroup);

    ApiResponse<AccountLimitStatusDTO> getPolicyStatus(String accountNumber);

    ApiResponse<AccountLimitStatusDTO> upsertPolicy(String accountNumber, UpdateLimitPolicyRequest request);

    ApiResponse<AccountLimitStatusDTO> blacklistAccount(String accountNumber, String reason);

    ApiResponse<AccountLimitStatusDTO> unblacklistAccount(String accountNumber);

    ApiResponse<List<FraudCheckRecordDTO>> getRecentChecks(String accountNumber);
}
