package com.fraud_limit_service.controller;

import com.fraud_limit_service.dto.AccountLimitStatusDTO;
import com.fraud_limit_service.dto.ApiResponse;
import com.fraud_limit_service.dto.BlacklistRequest;
import com.fraud_limit_service.dto.FraudCheckRecordDTO;
import com.fraud_limit_service.dto.UpdateLimitPolicyRequest;
import com.fraud_limit_service.service.FraudLimitService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.security.SecurityRequirement;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.web.bind.annotation.*;

import java.util.List;

// API xem hạn mức và các API quản trị để chỉnh hạn mức / bật tắt blacklist phục vụ demo luồng Saga Compensate
@RestController
@RequestMapping("/api/fraud")
@RequiredArgsConstructor
@Tag(name = "Fraud & Limit", description = "APIs kiểm tra hạn mức giao dịch, hạn mức ngày, velocity và danh sách đen")
@SecurityRequirement(name = "bearerAuth")
public class FraudLimitController {

    private final FraudLimitService fraudLimitService;

    @GetMapping("/policies/{accountNumber}")
    @Operation(summary = "Xem hạn mức hiện tại và số tiền đã dùng/còn lại trong ngày")
    public ResponseEntity<ApiResponse<AccountLimitStatusDTO>> getPolicyStatus(@PathVariable String accountNumber) {
        return ResponseEntity.ok(fraudLimitService.getPolicyStatus(accountNumber));
    }

    @PutMapping("/admin/policies/{accountNumber}")
    @PreAuthorize("hasAuthority('ADMIN')")
    @Operation(summary = "Cập nhật hạn mức giao dịch, hạn mức ngày và velocity cho tài khoản (ADMIN)")
    public ResponseEntity<ApiResponse<AccountLimitStatusDTO>> updatePolicy(
            @PathVariable String accountNumber,
            @Valid @RequestBody UpdateLimitPolicyRequest request) {
        return ResponseEntity.ok(fraudLimitService.upsertPolicy(accountNumber, request));
    }

    @PostMapping("/admin/blacklist/{accountNumber}")
    @PreAuthorize("hasAuthority('ADMIN')")
    @Operation(summary = "Đưa tài khoản vào danh sách đen để chặn chuyển tiền (ADMIN)")
    public ResponseEntity<ApiResponse<AccountLimitStatusDTO>> blacklistAccount(
            @PathVariable String accountNumber,
            @Valid @RequestBody BlacklistRequest request) {
        return ResponseEntity.ok(fraudLimitService.blacklistAccount(accountNumber, request.getReason()));
    }

    @DeleteMapping("/admin/blacklist/{accountNumber}")
    @PreAuthorize("hasAuthority('ADMIN')")
    @Operation(summary = "Gỡ tài khoản khỏi danh sách đen (ADMIN)")
    public ResponseEntity<ApiResponse<AccountLimitStatusDTO>> unblacklistAccount(@PathVariable String accountNumber) {
        return ResponseEntity.ok(fraudLimitService.unblacklistAccount(accountNumber));
    }

    @GetMapping("/admin/checks/{accountNumber}")
    @PreAuthorize("hasAuthority('ADMIN')")
    @Operation(summary = "Xem 50 lần kiểm tra hạn mức/gian lận gần nhất của tài khoản (ADMIN)")
    public ResponseEntity<ApiResponse<List<FraudCheckRecordDTO>>> getRecentChecks(@PathVariable String accountNumber) {
        return ResponseEntity.ok(fraudLimitService.getRecentChecks(accountNumber));
    }
}
