package com.user_account_service_service.controller;

import com.user_account_service_service.dto.AccountBalanceSnapshot;
import com.user_account_service_service.dto.ApiResponse;
import com.user_account_service_service.dto.InternalBalanceOperationRequest;
import com.user_account_service_service.dto.InternalTransferRequest;
import com.user_account_service_service.dto.InternalTransferResponse;
import com.user_account_service_service.service.AccountsService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/internal/accounts")
@RequiredArgsConstructor
public class InternalAccountController {

    private final AccountsService accountsService;

    // Endpoint nội bộ chỉ dành cho transaction-service gọi qua Feign (không mở công khai qua Gateway)
    @PostMapping("/transfer")
    public ResponseEntity<ApiResponse<InternalTransferResponse>> transfer(
            @Valid @RequestBody InternalTransferRequest request,

            @RequestHeader("banknow-correlation-id")
            String correlationId) {

        return ResponseEntity.ok(
                accountsService.transfer(request, correlationId)
        );
    }

    // Nạp tiền đồng bộ (chỉ ADMIN) có khóa dòng FOR UPDATE và kiểm tra trùng reference
    @PostMapping("/deposit")
    @PreAuthorize("hasAuthority('ADMIN')")
    public ResponseEntity<ApiResponse<AccountBalanceSnapshot>> deposit(
            @Valid @RequestBody InternalBalanceOperationRequest request,
            @RequestHeader("banknow-correlation-id") String correlationId) {

        return ResponseEntity.ok(
                accountsService.deposit(request, correlationId)
        );
    }

    // Rút tiền đồng bộ (chỉ chủ tài khoản) có khóa dòng FOR UPDATE, tránh race condition rút âm tiền
    @PostMapping("/withdraw")
    public ResponseEntity<ApiResponse<AccountBalanceSnapshot>> withdraw(
            @Valid @RequestBody InternalBalanceOperationRequest request,
            @RequestHeader("banknow-correlation-id") String correlationId) {

        return ResponseEntity.ok(
                accountsService.withdraw(request, correlationId)
        );
    }
}
