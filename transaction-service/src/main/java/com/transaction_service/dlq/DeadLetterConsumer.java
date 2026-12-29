package com.transaction_service.dlq;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;

@Component
@Slf4j
@RequiredArgsConstructor
public class DeadLetterConsumer {

    private static final String DLT_SUFFIX = "-dlt";
    private static final String EVENT_TYPE_HEADER = "eventType";

    private final DeadLetterMessageRepository deadLetterMessageRepository;

    // Không gắn @RetryableTopic ở đây để tránh sinh topic -dlt-dlt và lặp vô hạn
    @KafkaListener(
            topics = {
                    "${app.kafka.topics.dlt-account-command}",
                    "${app.kafka.topics.dlt-fraud-command}",
                    "${app.kafka.topics.dlt-transfer-reply}",
                    "${app.kafka.topics.dlt-transaction-completed}",
                    "${app.kafka.topics.dlt-user-registered}"
            },
            groupId = "${app.kafka.dlq.group-id}"
    )
    public void consumeDeadLetter(ConsumerRecord<String, String> record) {
        String dltTopic = record.topic();
        String originalTopic = readHeader(record, KafkaHeaders.DLT_ORIGINAL_TOPIC);
        if (originalTopic == null || originalTopic.isBlank()) {
            originalTopic = dltTopic.endsWith(DLT_SUFFIX)
                    ? dltTopic.substring(0, dltTopic.length() - DLT_SUFFIX.length())
                    : dltTopic;
        }

        String exceptionClass = readHeader(record, KafkaHeaders.DLT_EXCEPTION_FQCN);
        String errorMessage = readHeader(record, KafkaHeaders.DLT_EXCEPTION_MESSAGE);
        String eventType = readHeader(record, EVENT_TYPE_HEADER);

        DeadLetterMessage message = DeadLetterMessage.builder()
                .originalTopic(truncate(originalTopic, 200))
                .dltTopic(truncate(dltTopic, 220))
                .messageKey(truncate(record.key(), 200))
                .payload(record.value())
                .eventType(truncate(eventType, 150))
                .exceptionClass(truncate(exceptionClass, 300))
                .errorMessage(truncate(errorMessage, 2000))
                .status(DeadLetterStatus.NEW)
                .replayCount(0)
                .failedAt(LocalDateTime.now())
                .build();

        DeadLetterMessage saved = deadLetterMessageRepository.save(message);

        log.warn(
                "Captured dead-letter message. id={}, dltTopic={}, originalTopic={}, key={}, eventType={}, exceptionClass={}",
                saved.getId(),
                saved.getDltTopic(),
                saved.getOriginalTopic(),
                saved.getMessageKey(),
                saved.getEventType(),
                saved.getExceptionClass()
        );
    }

    private String readHeader(ConsumerRecord<String, String> record, String headerName) {
        Header header = record.headers().lastHeader(headerName);
        if (header == null || header.value() == null) {
            return null;
        }
        return new String(header.value(), StandardCharsets.UTF_8);
    }

    private String truncate(String value, int maxLength) {
        if (value == null || value.length() <= maxLength) {
            return value;
        }
        return value.substring(0, maxLength);
    }
}
