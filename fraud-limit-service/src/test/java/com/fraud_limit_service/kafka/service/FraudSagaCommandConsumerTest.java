package com.fraud_limit_service.kafka.service;

import com.fraud_limit_service.kafka.dto.FraudSagaCommand;
import com.fraud_limit_service.service.FraudLimitService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.test.util.ReflectionTestUtils;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;

@ExtendWith(MockitoExtension.class)
class FraudSagaCommandConsumerTest {

    private static final String CONSUMER_GROUP = "fraud-limit-group";

    @Mock
    private FraudLimitService fraudLimitService;

    private ObjectMapper objectMapper;
    private FraudSagaCommandConsumer consumer;

    @BeforeEach
    void setUp() {
        objectMapper = JsonMapper.builder().build();
        consumer = new FraudSagaCommandConsumer(fraudLimitService, objectMapper);
        ReflectionTestUtils.setField(consumer, "consumerGroup", CONSUMER_GROUP);
    }

    @Test
    void consumeFraudCommand_deserializesJsonStringAndDelegates() {
        FraudSagaCommand original = FraudSagaCommand.builder()
                .eventId(UUID.randomUUID())
                .commandType("VALIDATE_FRAUD_LIMIT")
                .sagaId(UUID.randomUUID())
                .transactionReference("TRF-JSON-1")
                .fromAccountNumber("0000000001")
                .toAccountNumber("0000000002")
                .amount(new BigDecimal("1500000"))
                .currency("VND")
                .correlationId("corr-json")
                .occurredAt(Instant.now())
                .build();

        String json = objectMapper.writeValueAsString(original);
        ConsumerRecord<String, String> record = new ConsumerRecord<>(
                "banking.saga.fraud.command.v1", 0, 0L, "TRF-JSON-1", json);

        consumer.consumeFraudCommand(record);

        ArgumentCaptor<FraudSagaCommand> captor = ArgumentCaptor.forClass(FraudSagaCommand.class);
        verify(fraudLimitService).handleSagaCommand(captor.capture(), eq(CONSUMER_GROUP));
        FraudSagaCommand received = captor.getValue();
        assertEquals(original.getEventId(), received.getEventId());
        assertEquals("VALIDATE_FRAUD_LIMIT", received.getCommandType());
        assertEquals("TRF-JSON-1", received.getTransactionReference());
        assertEquals(new BigDecimal("1500000"), received.getAmount());
    }
}
