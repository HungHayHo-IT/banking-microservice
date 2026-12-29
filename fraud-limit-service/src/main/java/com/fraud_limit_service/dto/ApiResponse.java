package com.fraud_limit_service.dto;

import com.fasterxml.jackson.annotation.JsonInclude;

// Cấu trúc response chuẩn đồng bộ với các microservice khác trong hệ thống
@JsonInclude(JsonInclude.Include.NON_NULL)
public record ApiResponse<T>(
        int statusCode,
        String message,
        T data
) {
}
