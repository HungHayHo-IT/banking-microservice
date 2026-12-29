package com.transaction_service.dlq;

public enum DeadLetterStatus {
    NEW,
    REPLAYED,
    RESOLVED
}
