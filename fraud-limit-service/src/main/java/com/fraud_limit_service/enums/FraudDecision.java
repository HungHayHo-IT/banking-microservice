package com.fraud_limit_service.enums;

// Kết quả đánh giá rủi ro/hạn mức cho một giao dịch trong Transfer Saga:
// APPROVED (đã duyệt và cộng tạm vào hạn mức ngày), REJECTED (từ chối), COMPENSATED (đã hoàn hạn mức ngày do bước sau lỗi)
public enum FraudDecision {
    APPROVED,
    REJECTED,
    COMPENSATED
}
