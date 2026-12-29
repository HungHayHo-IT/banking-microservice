package com.user_account_service_service.service;

import com.user_account_service_service.dto.AccountBalanceSnapshot;
import com.user_account_service_service.dto.AccountDTO;
import com.user_account_service_service.dto.ApiResponse;
import com.user_account_service_service.dto.InternalBalanceOperationRequest;
import com.user_account_service_service.dto.InternalTransferRequest;
import com.user_account_service_service.dto.InternalTransferResponse;
import com.user_account_service_service.enums.AccountStatus;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;

public interface AccountsService {
    ApiResponse<AccountDTO> getMyAccount();

    ApiResponse<AccountDTO> getAccountNumber(String accountNumber,String correlationId);

    ApiResponse<AccountDTO> changeAccountStatus(String accountNumber, AccountStatus status);

    ApiResponse<Page<AccountDTO>> getAllAccounts(Pageable pageable);

    ApiResponse<InternalTransferResponse> transfer(
            InternalTransferRequest request,
            String correlationId
    );

    ApiResponse<AccountBalanceSnapshot> deposit(
            InternalBalanceOperationRequest request,
            String correlationId
    );

    ApiResponse<AccountBalanceSnapshot> withdraw(
            InternalBalanceOperationRequest request,
            String correlationId
    );

}
