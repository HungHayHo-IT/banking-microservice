package com.transaction_service.saga;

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
public class TransferSagaReplyConsumer {

    private final TransferSagaOrchestrator transferSagaOrchestrator;
    private final ObjectMapper objectMapper;
    private final String consumerGroup;

    public TransferSagaReplyConsumer(
            TransferSagaOrchestrator transferSagaOrchestrator,
            ObjectMapper objectMapper,
            @Value("${app.kafka.saga.reply-group-id:transaction-saga-orchestrator-v1}") String consumerGroup
    ) {
        this.transferSagaOrchestrator = transferSagaOrchestrator;
        this.objectMapper = objectMapper;
        this.consumerGroup = consumerGroup;
    }

    @RetryableTopic(
            attempts = "4",
            backOff = @BackOff(delay = 1000, multiplier = 3.0),
            dltTopicSuffix = "-dlt"
    )
    @KafkaListener(
            topics = "${app.kafka.topics.saga-transfer-reply}",
            groupId = "${app.kafka.saga.reply-group-id:transaction-saga-orchestrator-v1}"
    )
    public void consumeSagaReply(ConsumerRecord<String, String> record) {
        log.info("Received TransferSagaReply. topic={}, partition={}, offset={}, key={}",
                record.topic(), record.partition(), record.offset(), record.key());

        TransferSagaReply reply = objectMapper.readValue(record.value(), TransferSagaReply.class);
        transferSagaOrchestrator.handleReply(reply, consumerGroup);
    }
}
