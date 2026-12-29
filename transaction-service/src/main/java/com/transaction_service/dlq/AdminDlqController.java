package com.transaction_service.dlq;

import com.transaction_service.dto.ApiResponse;
import com.transaction_service.exception.BadRequestException;
import io.swagger.v3.oas.annotations.security.SecurityRequirement;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.http.ResponseEntity;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;

@RestController
@RequiredArgsConstructor
@RequestMapping("/api/admin/dlq")
@PreAuthorize("hasAuthority('ADMIN')")
@Tag(name = "Admin - DLQ", description = "APIs quản lý Dead Letter Queue và Replay message lỗi (chỉ ADMIN)")
@SecurityRequirement(name = "bearerAuth")
public class AdminDlqController {

    private final DlqService dlqService;

    @GetMapping
    public ResponseEntity<ApiResponse<Page<DeadLetterMessage>>> listMessages(
            @RequestParam(required = false) DeadLetterStatus status,
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "20") int size
    ) {
        if (page < 0 || size <= 0 || size > 100) {
            throw new BadRequestException("page must be >= 0 and size must be between 1 and 100");
        }

        Pageable pageable = PageRequest.of(page, size, Sort.by(Sort.Direction.DESC, "failedAt"));
        Page<DeadLetterMessage> messages = dlqService.getMessages(status, pageable);
        return ResponseEntity.ok(new ApiResponse<>(200, "Dead letter messages retrieved", messages));
    }

    @PostMapping("/{id}/replay")
    public ResponseEntity<ApiResponse<DeadLetterMessage>> replayMessage(@PathVariable UUID id) {
        DeadLetterMessage replayed = dlqService.replayMessage(id);
        return ResponseEntity.ok(new ApiResponse<>(200, "Dead letter message replayed", replayed));
    }

    @PatchMapping("/{id}/resolve")
    public ResponseEntity<ApiResponse<DeadLetterMessage>> resolveMessage(@PathVariable UUID id) {
        DeadLetterMessage resolved = dlqService.resolveMessage(id);
        return ResponseEntity.ok(new ApiResponse<>(200, "Dead letter message resolved", resolved));
    }
}
