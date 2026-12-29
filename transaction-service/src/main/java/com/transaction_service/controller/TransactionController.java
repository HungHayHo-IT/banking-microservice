package com.transaction_service.controller;

import com.transaction_service.dto.*;
import com.transaction_service.enums.TransactionDirection;
import com.transaction_service.saga.TransferSagaOrchestrator;
import com.transaction_service.saga.TransferSagaResponse;
import com.transaction_service.service.TransactionService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import io.swagger.v3.oas.annotations.security.SecurityRequirement;
import io.swagger.v3.oas.annotations.tags.Tag;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.List;

@RestController
@RequiredArgsConstructor
@RequestMapping("/api/transactions")
@Tag(name = "Transaction", description = "APIs thực hiện và tra cứu giao dịch của người dùng đang đăng nhập")
@SecurityRequirement(name = "bearerAuth")
public class TransactionController {

    private final Logger logger = LoggerFactory.getLogger(TransactionController.class);
    private final TransactionService transactionService;
    private final TransferSagaOrchestrator transferSagaOrchestrator;

    @PostMapping("/transfer")
    @Operation(
            summary = "Chuyển khoản giữa 2 tài khoản (Transfer Saga)",
            description = "Khởi tạo Transfer Saga bất đồng bộ (Reserve -> Fraud/Limit Check -> Settle) kèm Idempotency-Key. " +
                    "Trả về 202 Accepted; kiểm tra tiến trình qua GET /api/transactions/{reference}/saga."
    )
    @ApiResponses(value = {
            @io.swagger.v3.oas.annotations.responses.ApiResponse(responseCode = "202", description = "Yêu cầu chuyển khoản đã được tiếp nhận"),
            @io.swagger.v3.oas.annotations.responses.ApiResponse(responseCode = "400", description = "Dữ liệu đầu vào không hợp lệ"),
            @io.swagger.v3.oas.annotations.responses.ApiResponse(responseCode = "401", description = "Người dùng chưa đăng nhập hoặc token không hợp lệ"),
            @io.swagger.v3.oas.annotations.responses.ApiResponse(responseCode = "403", description = "Không có quyền chuyển tiền từ tài khoản nguồn"),
            @io.swagger.v3.oas.annotations.responses.ApiResponse(responseCode = "404", description = "Không tìm thấy tài khoản nguồn"),
            @io.swagger.v3.oas.annotations.responses.ApiResponse(responseCode = "409", description = "Idempotency-Key bị tái sử dụng với payload khác")
    })
    public ResponseEntity<ApiResponse<TransferSagaResponse>> transfer(
            @Valid @RequestBody TransferRequest request,
            @RequestHeader(value = "banknow-correlation-id", required = false) String correlationId,
            @RequestHeader(value = "Idempotency-Key", required = false) String idempotencyKey
    ) {
        TransferSagaResponse sagaResponse =
                transferSagaOrchestrator.startTransferSaga(request, correlationId, idempotencyKey);
        return ResponseEntity
                .status(HttpStatus.ACCEPTED)
                .body(new ApiResponse<>(202, "Transfer request accepted", sagaResponse));
    }

    @GetMapping("/{reference}/saga")
    @Operation(
            summary = "Tra cứu trạng thái Transfer Saga theo reference",
            description = "Trả về trạng thái hiện tại của Transfer Saga và giao dịch tương ứng."
    )
    public ResponseEntity<ApiResponse<TransferSagaResponse>> getSagaStatus(@PathVariable String reference) {
        return ResponseEntity.ok(
                new ApiResponse<>(200, "Saga status retrieved", transferSagaOrchestrator.getSagaStatus(reference))
        );
    }

    @PostMapping("/withdraw")
    @Operation(
            summary = "Rút tiền từ tài khoản",
            description = "Thực hiện rút tiền từ fromAccountNumber. Sau khi xử lý thành công, hệ thống sẽ publish " +
                    "sự kiện Kafka (balance-update-events) để cập nhật số dư."
    )
    @ApiResponses(value = {
            @io.swagger.v3.oas.annotations.responses.ApiResponse(responseCode = "200", description = "Rút tiền thành công"),
            @io.swagger.v3.oas.annotations.responses.ApiResponse(responseCode = "400", description = "Dữ liệu đầu vào không hợp lệ, hoặc số dư không đủ"),
            @io.swagger.v3.oas.annotations.responses.ApiResponse(responseCode = "401", description = "Người dùng chưa đăng nhập hoặc token không hợp lệ"),
            @io.swagger.v3.oas.annotations.responses.ApiResponse(responseCode = "404", description = "Không tìm thấy tài khoản nguồn")
    })
    public ResponseEntity<ApiResponse<TransactionDTO>> withdraw(
            @Valid @RequestBody WithdrawRequest request,
            @RequestHeader("banknow-correlation-id")
            String correlationId
    ) {
        return ResponseEntity
                .status(HttpStatus.CREATED)
                .body(transactionService.withdraw(request, correlationId));
    }

    @GetMapping("/history")
    @Operation(
            summary = "Tra cứu lịch sử giao dịch theo khoảng thời gian",
            description = "Trả về danh sách giao dịch của một tài khoản trong khoảng [start, end]. " +
                    "Nếu 'start' bỏ trống, mặc định lấy từ 2026-01-01. Nếu 'end' bỏ trống, mặc định lấy đến thời điểm hiện tại."
    )
    @ApiResponses(value = {
            @io.swagger.v3.oas.annotations.responses.ApiResponse(responseCode = "200", description = "Lấy lịch sử giao dịch thành công"),
            @io.swagger.v3.oas.annotations.responses.ApiResponse(responseCode = "401", description = "Người dùng chưa đăng nhập hoặc token không hợp lệ"),
            @io.swagger.v3.oas.annotations.responses.ApiResponse(responseCode = "404", description = "Không tìm thấy tài khoản với accountNumber đã cho")
    })
    public ResponseEntity<ApiResponse<List<TransactionDTO>>> getHistory(
            @Parameter(description = "Số tài khoản cần tra cứu lịch sử", required = true, example = "1234567890")
            @RequestParam String accountNumber,

            @Parameter(description = "Ngày bắt đầu (định dạng yyyy-MM-dd). Mặc định 2026-01-01 nếu bỏ trống", example = "2026-01-01")
            @RequestParam(required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE) LocalDate start,

            @Parameter(description = "Ngày kết thúc (định dạng yyyy-MM-dd). Mặc định là thời điểm hiện tại nếu bỏ trống", example = "2026-07-12")
            @RequestParam(required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE) LocalDate end
    ) {
        // convert the start date to LocalDateTime if it is provided else assign January 2026 as the start day time
        LocalDateTime startDate = (start != null)
                ? start.atStartOfDay()
                : LocalDateTime.of(2026, 1, 1, 0, 0);

        LocalDateTime endDate = (end != null)
                ? end.atTime(LocalTime.MAX)
                : LocalDateTime.now();

        return ResponseEntity.ok(transactionService.getTransactionHistory(accountNumber, startDate, endDate));
    }

    @GetMapping("/history/direction")
    @Operation(
            summary = "Tra cứu lịch sử giao dịch theo chiều giao dịch",
            description = "Trả về danh sách giao dịch của một tài khoản, lọc theo chiều CREDIT (ghi có) hoặc DEBIT (ghi nợ)."
    )
    @ApiResponses(value = {
            @io.swagger.v3.oas.annotations.responses.ApiResponse(responseCode = "200", description = "Lấy lịch sử giao dịch thành công"),
            @io.swagger.v3.oas.annotations.responses.ApiResponse(responseCode = "401", description = "Người dùng chưa đăng nhập hoặc token không hợp lệ"),
            @io.swagger.v3.oas.annotations.responses.ApiResponse(responseCode = "404", description = "Không tìm thấy tài khoản với accountNumber đã cho")
    })
    public ResponseEntity<ApiResponse<List<TransactionDTO>>> getHistoryByDirection(
            @Parameter(description = "Số tài khoản cần tra cứu lịch sử", required = true, example = "1234567890")
            @RequestParam String accountNumber,

            @Parameter(description = "Chiều giao dịch cần lọc", required = true, example = "CREDIT",
                    schema = @Schema(implementation = TransactionDirection.class))
            @RequestParam TransactionDirection direction
    ) {
        return ResponseEntity.ok(transactionService.getMyTransactionHistoryByDirection(accountNumber, direction));
    }

    @GetMapping("/reference/{reference}")
    @Operation(
            summary = "Tra cứu giao dịch theo mã tham chiếu",
            description = "Trả về thông tin chi tiết một giao dịch dựa trên mã tham chiếu (reference) duy nhất."
    )
    @ApiResponses(value = {
            @io.swagger.v3.oas.annotations.responses.ApiResponse(responseCode = "200", description = "Tìm thấy giao dịch"),
            @io.swagger.v3.oas.annotations.responses.ApiResponse(responseCode = "401", description = "Người dùng chưa đăng nhập hoặc token không hợp lệ"),
            @io.swagger.v3.oas.annotations.responses.ApiResponse(responseCode = "404", description = "Không tìm thấy giao dịch với reference đã cho")
    })
    public ResponseEntity<ApiResponse<TransactionDTO>> getTransactionByReference(
            @Parameter(description = "Mã tham chiếu giao dịch", required = true, example = "TXN-20260712-0001")
            @PathVariable String reference
    ) {
        return ResponseEntity.ok(transactionService.getTransactionByReference(reference));
    }
}