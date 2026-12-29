package com.transaction_service.dlq;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.Lob;
import jakarta.persistence.Table;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.time.LocalDateTime;
import java.util.UUID;

@Entity
@Table(
        name = "dead_letter_messages",
        indexes = {
                @Index(name = "idx_dlq_status_failed_at", columnList = "status, failed_at")
        }
)
@Getter
@Setter
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class DeadLetterMessage {

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    private UUID id;

    @Column(name = "original_topic", nullable = false, length = 200)
    private String originalTopic;

    @Column(name = "dlt_topic", nullable = false, length = 220)
    private String dltTopic;

    @Column(name = "message_key", length = 200)
    private String messageKey;

    // Lưu nguyên văn JSON/chuỗi lỗi để điều tra và gửi lại y nguyên khi replay
    @Lob
    @Column(name = "payload", columnDefinition = "LONGTEXT")
    private String payload;

    @Column(name = "event_type", length = 150)
    private String eventType;

    @Column(name = "exception_class", length = 300)
    private String exceptionClass;

    @Column(name = "error_message", length = 2000)
    private String errorMessage;

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false, length = 20)
    private DeadLetterStatus status;

    @Builder.Default
    @Column(name = "replay_count", nullable = false)
    private Integer replayCount = 0;

    @Column(name = "failed_at", nullable = false)
    private LocalDateTime failedAt;

    @Column(name = "replayed_at")
    private LocalDateTime replayedAt;

    @Column(name = "resolved_at")
    private LocalDateTime resolvedAt;
}
