package com.user_account_service_service.kafka.service;

import com.user_account_service_service.kafka.dto.AccountSagaCommand;
import com.user_account_service_service.service.AccountSagaService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.BackOff;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.stereotype.Service;
import tools.jackson.databind.ObjectMapper;

@Service
@Slf4j
@RequiredArgsConstructor
public class AccountSagaCommandConsumer {

    private final AccountSagaService accountSagaService;
    private final ObjectMapper objectMapper;

    @Value("${spring.kafka.consumer.group-id}")
    private String consumerGroup;

    // Retry tối đa 4 lần (chờ 1s -> 3s -> 9s). Nếu vẫn lỗi thì tự đẩy sang topic *-dlt để Admin kiểm tra/replay.
    @RetryableTopic(
            attempts = "4",
            backOff = @BackOff(delay = 1000, multiplier = 3.0),
            dltTopicSuffix = "-dlt"
    )
    @KafkaListener(
            topics = "${app.kafka.topics.saga-account-command}",
            groupId = "${spring.kafka.consumer.group-id}"
    )
    public void consumeAccountCommand(ConsumerRecord<String, String> record) {
        log.info(
                "Received AccountSagaCommand. topic={}, partition={}, offset={}, key={}",
                record.topic(),
                record.partition(),
                record.offset(),
                record.key()
        );

        // Nhận JSON dạng String để không phụ thuộc package class giữa các service; parse bằng Jackson 3
        AccountSagaCommand command = objectMapper.readValue(record.value(), AccountSagaCommand.class);
        accountSagaService.handleCommand(command, consumerGroup);
    }
}
