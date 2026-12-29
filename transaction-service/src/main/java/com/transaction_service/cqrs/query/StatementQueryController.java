package com.transaction_service.cqrs.query;

import com.transaction_service.dto.ApiResponse;
import com.transaction_service.enums.TransactionDirection;
import com.transaction_service.enums.TransactionType;
import com.transaction_service.exception.BadRequestException;
import io.swagger.v3.oas.annotations.security.SecurityRequirement;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.data.web.PageableDefault;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.format.DateTimeParseException;

@RestController
@RequiredArgsConstructor
@RequestMapping("/api/statements")
@Tag(name = "Statements", description = "APIs tra cứu sao kê và thống kê dòng tiền theo mô hình CQRS")
@SecurityRequirement(name = "bearerAuth")
public class StatementQueryController {

    private final StatementQueryService statementQueryService;

    @GetMapping("/{accountNumber}")
    public ResponseEntity<ApiResponse<Page<AccountStatementView>>> getStatements(
            @PathVariable String accountNumber,
            @RequestParam(required = false) String from,
            @RequestParam(required = false) String to,
            @RequestParam(required = false) TransactionDirection direction,
            @RequestParam(required = false) TransactionType type,
            @PageableDefault(size = 20, sort = "occurredAt", direction = Sort.Direction.DESC) Pageable pageable,
            @RequestHeader(value = "banknow-correlation-id", required = false) String correlationId
    ) {
        LocalDateTime fromDateTime = parseDateTime(from, false);
        LocalDateTime toDateTime = parseDateTime(to, true);

        Page<AccountStatementView> statements = statementQueryService.getStatements(
                accountNumber, fromDateTime, toDateTime, direction, type, pageable, correlationId
        );
        return ResponseEntity.ok(new ApiResponse<>(200, "Account statements retrieved", statements));
    }

    @GetMapping("/{accountNumber}/summary")
    public ResponseEntity<ApiResponse<AccountSummaryDTO>> getAccountSummary(
            @PathVariable String accountNumber,
            @RequestHeader(value = "banknow-correlation-id", required = false) String correlationId
    ) {
        AccountSummaryDTO summary = statementQueryService.getAccountSummary(accountNumber, correlationId);
        return ResponseEntity.ok(new ApiResponse<>(200, "Account summary retrieved", summary));
    }

    private LocalDateTime parseDateTime(String value, boolean endOfDay) {
        if (value == null || value.isBlank()) {
            return null;
        }
        String trimmed = value.trim();
        try {
            if (trimmed.contains("T")) {
                return LocalDateTime.parse(trimmed);
            }
            LocalDate date = LocalDate.parse(trimmed);
            return endOfDay ? date.atTime(LocalTime.MAX) : date.atStartOfDay();
        } catch (DateTimeParseException ex) {
            throw new BadRequestException("Invalid date/time format: " + value);
        }
    }
}
