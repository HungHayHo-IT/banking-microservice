package com.user_account_service_service.service;

import com.user_account_service_service.kafka.dto.AccountSagaCommand;

public interface AccountSagaService {

    void handleCommand(AccountSagaCommand command, String consumerGroup);
}
