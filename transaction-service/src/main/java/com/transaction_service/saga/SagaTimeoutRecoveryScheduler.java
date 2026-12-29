package com.transaction_service.saga;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
@Slf4j
public class SagaTimeoutRecoveryScheduler {

    private final TransferSagaOrchestrator transferSagaOrchestrator;

    @Scheduled(fixedDelay = 30000)
    public void recoverTimedOutSagas() {
        try {
            transferSagaOrchestrator.recoverTimedOutSagas();
        } catch (RuntimeException exception) {
            log.error("Failed to recover timed-out transfer sagas", exception);
        }
    }
}
