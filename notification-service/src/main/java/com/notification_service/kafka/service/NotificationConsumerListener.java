package com.notification_service.kafka.service;

import com.notification_service.entity.ProcessedEvent;
import com.notification_service.enums.transaction.Currency;
import com.notification_service.enums.transaction.TransactionDirection;
import com.notification_service.enums.transaction.TransactionStatus;
import com.notification_service.kafka.dto.BalanceUpdateEvent;
import com.notification_service.kafka.dto.TransactionCompletedEvent;
import com.notification_service.kafka.dto.UserRegisteredEvent;
import com.notification_service.repository.ProcessedEventRepository;
import com.notification_service.service.EmailService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.BackOff;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.stereotype.Service;
import tools.jackson.databind.ObjectMapper;

import java.time.LocalDateTime;

@Service
@Slf4j
@RequiredArgsConstructor
public class NotificationConsumerListener {

    private static final String BANK_VAULT_ACCOUNT = "BANK_NOW_VAULT";

    private final EmailService emailService;
    private final ProcessedEventRepository processedEventRepository;
    private final ObjectMapper objectMapper;

    @Value("${spring.kafka.consumer.group-id}")
    private String consumerGroup;

    // Retry tối đa 4 lần (1s -> 3s -> 9s), quá số lần sẽ đẩy sang banking.user.registered.v1-dlt
    @RetryableTopic(
            attempts = "4",
            backOff = @BackOff(delay = 1000, multiplier = 3.0),
            dltTopicSuffix = "-dlt"
    )
    @KafkaListener(
            topics = "${app.kafka.topics.user-registered}",
            groupId = "${spring.kafka.consumer.group-id}"
    )
    public void consumeUserRegisteredEvent(ConsumerRecord<String, String> record) {
        UserRegisteredEvent event = objectMapper.readValue(record.value(), UserRegisteredEvent.class);

        // Chống gửi email chào mừng trùng nếu Kafka giao lại message cũ
        if (event.getEventId() != null &&
                processedEventRepository.existsByEventIdAndConsumerGroup(event.getEventId(), consumerGroup)) {
            log.warn("Duplicate event detected. eventId={}, consumerGroup={}",
                    event.getEventId(), consumerGroup);
            return;
        }

        log.info(
                "Received UserRegisteredEvent. topic={}, partition={}, offset={}, key={}, eventId={}, email={}",
                record.topic(),
                record.partition(),
                record.offset(),
                record.key(),
                event.getEventId(),
                event.getEmail()
        );

        emailService.sendWelcomeEmail(event);

        if (event.getEventId() != null) {
            processedEventRepository.save(
                    ProcessedEvent.builder()
                            .eventId(event.getEventId())
                            .consumerGroup(consumerGroup)
                            .processedAt(LocalDateTime.now())
                            .build()
            );
        }

        log.info("UserRegisteredEvent processed successfully. eventId={}", event.getEventId());
    }

    // Retry tối đa 4 lần (1s -> 3s -> 9s), quá số lần sẽ đẩy sang banking.transaction.completed.v1-dlt
    @RetryableTopic(
            attempts = "4",
            backOff = @BackOff(delay = 1000, multiplier = 3.0),
            dltTopicSuffix = "-dlt"
    )
    @KafkaListener(
            topics = "${app.kafka.topics.transaction-completed}",
            groupId = "${spring.kafka.consumer.group-id}"
    )
    public void consumeTransactionCompletedEvent(ConsumerRecord<String, String> record) {
        TransactionCompletedEvent event = objectMapper.readValue(record.value(), TransactionCompletedEvent.class);

        log.info(
                "Received TransactionCompletedEvent. topic={}, partition={}, offset={}, key={}, eventId={}, reference={}",
                record.topic(),
                record.partition(),
                record.offset(),
                record.key(),
                event.getEventId(),
                event.getTransactionReference()
        );

        // Bỏ qua event trùng theo (eventId, consumerGroup)
        if (event.getEventId() != null &&
                processedEventRepository.existsByEventIdAndConsumerGroup(event.getEventId(), consumerGroup)) {

            log.warn("Duplicate TransactionCompletedEvent. eventId={}, reference={}",
                    event.getEventId(), event.getTransactionReference());
            return;
        }

        // TRANSFER gửi cả 2 bên; DEPOSIT/WITHDRAWAL tự bỏ qua phía tài khoản quỹ BANK_NOW_VAULT
        if (shouldNotify(event.getFromAccountNumber(), event.getFromEmail())) {
            emailService.sendTransactionAlertEmail(toBalanceAlert(event, TransactionDirection.DEBIT));
        }

        if (shouldNotify(event.getToAccountNumber(), event.getToEmail())) {
            emailService.sendTransactionAlertEmail(toBalanceAlert(event, TransactionDirection.CREDIT));
        }

        if (event.getEventId() != null) {
            processedEventRepository.save(
                    ProcessedEvent.builder()
                            .eventId(event.getEventId())
                            .consumerGroup(consumerGroup)
                            .processedAt(LocalDateTime.now())
                            .build()
            );
        }

        log.info("TransactionCompletedEvent processed successfully. eventId={}, reference={}",
                event.getEventId(), event.getTransactionReference());
    }

    // Chỉ gửi thông báo cho tài khoản khách hàng thật có email hợp lệ (bỏ qua quỹ nội bộ BANK_NOW_VAULT)
    private boolean shouldNotify(String accountNumber, String email) {
        return accountNumber != null
                && !accountNumber.isBlank()
                && !BANK_VAULT_ACCOUNT.equals(accountNumber)
                && email != null
                && !email.isBlank();
    }

    private BalanceUpdateEvent toBalanceAlert(
            TransactionCompletedEvent event,
            TransactionDirection direction) {

        boolean debit = TransactionDirection.DEBIT.equals(direction);

        return BalanceUpdateEvent.builder()
                .accountNumber(debit ? event.getFromAccountNumber() : event.getToAccountNumber())
                .email(debit ? event.getFromEmail() : event.getToEmail())
                .firstName(debit ? event.getFromFirstName() : event.getToFirstName())
                .currentBalance(debit ? event.getFromCurrentBalance() : event.getToCurrentBalance())
                .amount(event.getAmount())
                .currency(Currency.valueOf(event.getCurrency()))
                .transactionDirection(direction)
                .transactionStatus(TransactionStatus.valueOf(event.getStatus()))
                .reference(event.getTransactionReference())
                .description(event.getDescription())
                .correlationId(event.getCorrelationId())
                .build();
    }
}
