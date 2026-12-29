package com.user_account_service_service.enums;

// Vòng đời khoản tiền tạm giữ trong Transfer Saga:
// RESERVED (đã giữ) -> CAPTURED (đã trừ/quyết toán) hoặc RELEASED (đã hoàn lại do lỗi/bù trừ)
public enum AccountHoldStatus {
    RESERVED,
    CAPTURED,
    RELEASED
}
