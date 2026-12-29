package com.transaction_service.saga;

public enum TransferSagaState {
    INITIATED,
    RESERVING_FUNDS,
    CHECKING_FRAUD,
    SETTLING_TRANSFER,
    COMPLETED,
    COMPENSATING_FUNDS,
    COMPENSATING_ALL,
    COMPENSATED,
    FAILED;

    public boolean isTerminal() {
        return this == COMPLETED || this == COMPENSATED || this == FAILED;
    }
}
