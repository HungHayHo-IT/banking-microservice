package com.fraud_limit_service.kafka.service;

import com.fraud_limit_service.kafka.dto.FraudSagaCommand;
import com.fraud_limit_service.service.FraudLimitService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.BackOff;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.stereotype.Service;
import tools.jackson.databind.ObjectMapper;

// Consumer lắng nghe các lệnh kiểm tra hạn mức/gian lận và hoàn hạn mức từ transaction-service
@Service
@Slf4j
@RequiredArgsConstructor
public class FraudSagaCommandConsumer {

    private final FraudLimitService fraudLimitService;
    private final ObjectMapper objectMapper;

    @Value("${spring.kafka.consumer.group-id}")
    private String consumerGroup;

    // Retry tối đa 4 lần (1s -> 3s -> 9s). Nếu lỗi kỹ thuật liên tục sẽ đẩy sang banking.saga.fraud.command.v1-dlt
    @RetryableTopic(
            attempts = "4",
            backOff = @BackOff(delay = 1000, multiplier = 3.0),
            dltTopicSuffix = "-dlt"
    )
    @KafkaListener(
            topics = "${app.kafka.topics.saga-fraud-command}",
            groupId = "${spring.kafka.consumer.group-id}"
    )
    public void consumeFraudCommand(ConsumerRecord<String, String> record) {
        log.info("Received FraudSagaCommand. topic={}, partition={}, offset={}, key={}",
                record.topic(), record.partition(), record.offset(), record.key());

        // Nhận JSON dạng String và parse bằng Jackson 3 để không phụ thuộc package DTO giữa các service
        FraudSagaCommand command = objectMapper.readValue(record.value(), FraudSagaCommand.class);
        fraudLimitService.handleSagaCommand(command, consumerGroup);
    }
}
