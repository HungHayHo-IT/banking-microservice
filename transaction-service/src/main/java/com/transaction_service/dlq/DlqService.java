package com.transaction_service.dlq;

import com.transaction_service.exception.BadRequestException;
import com.transaction_service.exception.NotFoundException;
import com.transaction_service.exception.ServiceUnavailableException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Service
@Slf4j
@RequiredArgsConstructor
public class DlqService {

    private static final String EVENT_TYPE_HEADER = "eventType";
    private static final long KAFKA_SEND_TIMEOUT_SECONDS = 5L;

    private final DeadLetterMessageRepository deadLetterMessageRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;

    @Transactional(readOnly = true)
    public Page<DeadLetterMessage> getMessages(DeadLetterStatus status, Pageable pageable) {
        if (status != null) {
            return deadLetterMessageRepository.findByStatus(status, pageable);
        }
        return deadLetterMessageRepository.findAll(pageable);
    }

    @Transactional
    public DeadLetterMessage replayMessage(UUID id) {
        DeadLetterMessage message = deadLetterMessageRepository.findById(id)
                .orElseThrow(() -> new NotFoundException("Dead letter message not found: " + id));

        if (message.getStatus() == DeadLetterStatus.RESOLVED) {
            throw new BadRequestException("Cannot replay a resolved dead letter message: " + id);
        }

        if (message.getOriginalTopic() == null || message.getOriginalTopic().isBlank()) {
            throw new BadRequestException("Original topic is missing for dead letter message: " + id);
        }

        ProducerRecord<String, String> record = new ProducerRecord<>(
                message.getOriginalTopic(),
                message.getMessageKey(),
                message.getPayload()
        );

        if (message.getEventType() != null && !message.getEventType().isBlank()) {
            record.headers().add(
                    EVENT_TYPE_HEADER,
                    message.getEventType().getBytes(StandardCharsets.UTF_8)
            );
        }

        // Chờ broker xác nhận gửi thành công rồi mới cập nhật DB sang REPLAYED
        try {
            kafkaTemplate.send(record).get(KAFKA_SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            log.error("Interrupted while replaying dead letter message. id={}, topic={}",
                    id, message.getOriginalTopic(), exception);
            throw new ServiceUnavailableException("Interrupted while replaying dead letter message to Kafka");
        } catch (ExecutionException | TimeoutException | RuntimeException exception) {
            log.error("Failed to replay dead letter message. id={}, topic={}",
                    id, message.getOriginalTopic(), exception);
            throw new ServiceUnavailableException("Failed to replay dead letter message to Kafka");
        }

        int currentCount = message.getReplayCount() == null ? 0 : message.getReplayCount();
        message.setReplayCount(currentCount + 1);
        message.setStatus(DeadLetterStatus.REPLAYED);
        message.setReplayedAt(LocalDateTime.now());

        DeadLetterMessage saved = deadLetterMessageRepository.save(message);
        log.info("Replayed dead letter message. id={}, originalTopic={}, replayCount={}",
                saved.getId(), saved.getOriginalTopic(), saved.getReplayCount());
        return saved;
    }

    @Transactional
    public DeadLetterMessage resolveMessage(UUID id) {
        DeadLetterMessage message = deadLetterMessageRepository.findById(id)
                .orElseThrow(() -> new NotFoundException("Dead letter message not found: " + id));

        // Giữ nguyên resolvedAt cũ nếu admin gọi resolve lặp lại
        if (message.getStatus() == DeadLetterStatus.RESOLVED) {
            return message;
        }

        message.setStatus(DeadLetterStatus.RESOLVED);
        message.setResolvedAt(LocalDateTime.now());

        DeadLetterMessage saved = deadLetterMessageRepository.save(message);
        log.info("Resolved dead letter message. id={}", saved.getId());
        return saved;
    }
}
