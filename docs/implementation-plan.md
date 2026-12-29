# Implementation Plan: Nâng cấp Banking Microservices (Saga, CQRS, Outbox, Kafka Retry & DLQ)

## 1. Mục tiêu & Kiến trúc tổng thể

Nâng cấp dự án `banking-microservice` (Java 21, Spring Boot 4.1.0, Spring Cloud 2025.1.2, MySQL 8, Redis 7, Apache Kafka 3.8) từ mức CRUD cơ bản lên hệ thống Core Banking phân tán mức Junior/Mid-ready để đưa vào CV:

1. **Thêm microservice mới (`fraud-limit-service`, port `8084`)**: kiểm soát hạn mức mỗi giao dịch, hạn mức tổng theo ngày (có hoàn hạn mức), tần suất giao dịch (velocity) và danh sách đen tài khoản.
2. **Transfer Saga Orchestration qua Kafka + Transactional Outbox**: chuyển tiền đa bước `Reserve Funds -> Fraud/Limit Check -> Settle Transfer` (trả `202 Accepted` kèm `Idempotency-Key`), có luồng **Compensation (Release Hold + Hoàn hạn mức ngày)**, **Timeout Recovery**, và ghi **Double-Entry Ledger**.
3. **CQRS Event-driven Read Model** trong `transaction-service`: tách nhánh Command/Query, Kafka consumer dựng bảng sao kê (`account_statement_view`) và thống kê dòng tiền theo ngày (`daily_account_summary_view`) kèm Redis cache.
4. **Kafka Retry theo cấp + Dead Letter Queue (DLQ) & Replay**: chuẩn hóa retry/DLT toàn hệ thống, thu thập message lỗi vào bảng `dead_letter_messages` kèm Admin API xem và Replay.
5. **Dọn lỗi nền hiện có**: sửa `OutboxEventPublisher` đang hardcode `BalanceUpdateEvent`, sửa race condition ở `withdraw`/`deposit`, bỏ hardcode `kafka:29092` trong `notification-service`, và chuẩn hóa serializer/deserializer Kafka giữa các service trên Spring Boot 4.1.0.

### Sơ đồ kiến trúc tổng thể

```mermaid
flowchart LR
    Client["Client"] -->|"POST /transfer + Idempotency-Key"| GW["Gateway :8080"]
    GW --> TX["transaction-service :8082\nCommand + Saga Orchestrator + Outbox + DLQ Admin"]
    TX -->|"Command via Outbox/Kafka"| K[("Apache Kafka")]
    K -->|"Reserve/Settle/Release"| UA["user-account-service :8081\nAccount + Hold + Pessimistic Lock"]
    K -->|"Validate/Compensate Limit"| FL["fraud-limit-service :8084\nLimit + Velocity + Blacklist"]
    UA -->|"Saga Reply"| K
    FL -->|"Saga Reply"| K
    K -->|"Saga Reply"| TX
    TX -->|"TransactionCompletedEvent"| K
    K -->|"Projection Consumer"| CQRS["CQRS Query Side\nStatement & Summary Views + Redis"]
    K -->|"Notification Consumer"| NF["notification-service :8083"]
    K -->|"*-dlt topics"| DLQ["DLQ Consumer & Replay API"]
```

### Luồng Transfer Saga & State Machine

```mermaid
stateDiagram-v2
    [*] --> INITIATED
    INITIATED --> RESERVING_FUNDS: Outbox ReserveFundsCommand
    RESERVING_FUNDS --> CHECKING_FRAUD: FundsReserved
    RESERVING_FUNDS --> FAILED: FundsReserveFailed
    CHECKING_FRAUD --> SETTLING_TRANSFER: FraudApproved
    CHECKING_FRAUD --> COMPENSATING_FUNDS: FraudRejected
    SETTLING_TRANSFER --> COMPLETED: TransferSettled
    SETTLING_TRANSFER --> COMPENSATING_ALL: TransferSettleFailed
    COMPENSATING_FUNDS --> COMPENSATED: FundsReleased
    COMPENSATING_ALL --> COMPENSATED: FundsReleased + LimitCompensated
    COMPLETED --> [*]
    COMPENSATED --> [*]
    FAILED --> [*]
```

---

## 2. Chuẩn Kafka chung cho toàn hệ thống

- Toàn bộ Kafka producer/consumer dùng **`StringSerializer` / `StringDeserializer`** truyền UTF-8 JSON kèm header `eventType` và `correlationId`.
- Lợi ích: bỏ được cấu hình `spring.json.type.mapping` thủ công giữa các service, `OutboxEventPublisher` gửi thẳng chuỗi JSON lưu trong DB không cần deserialize lại, DLQ Replay gửi lại nguyên payload gốc không lỗi class, và tránh xung đột Jackson 2/3 trên Spring Boot 4.1.0.
- Danh sách topic chính:
  - `banking.saga.account.command.v1` (`RESERVE_FUNDS`, `SETTLE_TRANSFER`, `RELEASE_FUNDS`)
  - `banking.saga.fraud.command.v1` (`VALIDATE_FRAUD_LIMIT`, `COMPENSATE_DAILY_LIMIT`)
  - `banking.saga.transfer.reply.v1` (reply từ `user-account-service` và `fraud-limit-service` về Orchestrator)
  - `banking.transaction.completed.v1` (consumed song song bởi CQRS Projection và `notification-service`)
  - `banking.transaction.failed.v1`
  - `banking.user.registered.v1`
- Retry & DLT tự động bằng `@RetryableTopic` (backoff 1s -> 3s -> 9s -> đẩy sang `<topic>-dlt`).

---

## 3. Lưu ý thay đổi hành vi quan trọng

- **`POST /api/transactions/transfer`**: chuyển từ đồng bộ `200 OK` sang bất đồng bộ **`202 Accepted`** chuẩn Saga (trả về `reference`, `sagaId`, `status: PENDING`), nhận thêm header `Idempotency-Key`. Client kiểm tra tiến trình qua `GET /api/transactions/{reference}/saga`.
- **`RedisRateLimiter` ở `gateway-service`**: cấu hình hiện tại trong `GatewaySecurityConfig.java` là `new RedisRateLimiter(1, 1, 1)` (1 request/giây) dễ gây `429 Too Many Requests` khi poll trạng thái Saga hoặc demo liên tiếp; sẽ nâng lên `new RedisRateLimiter(20, 40, 1)`.

---

## 4. Kế hoạch triển khai theo 6 giai đoạn

### Giai đoạn 1: Dọn nền ở `user-account-service` và `notification-service`

#### `user-account-service`
- **`Account.java`**: thêm cột `reservedBalance` (`BigDecimal`, `nullable = false`, mặc định `BigDecimal.ZERO`) và helper `getAvailableBalance()` trả về `balance.subtract(reservedBalance)`.
- **`AccountDTO.java` & `AuthServiceImpl.java`**: khởi tạo `reservedBalance(BigDecimal.ZERO)` khi đăng ký tài khoản mới; expose `reservedBalance` và `availableBalance` trên DTO.
- **Entity & Repository mới**:
  - `AccountHold` (`account_holds`): `id` (UUID), `transactionReference` (unique), `accountNumber`, `amount`, `status` (`RESERVED`, `CAPTURED`, `RELEASED`), `createdAt`, `updatedAt`. Đảm bảo idempotency cho các lệnh `Reserve` / `Settle` / `Release`.
  - `AccountOperationLog` (`account_operation_logs`): khóa duy nhất `reference` để Deposit/Withdraw nội bộ không chạy trùng 2 lần.
  - `ProcessedEvent` (`processed_events`): unique `(eventId, consumerGroup)` chống tiêu thụ trùng Kafka event.
- **`InternalAccountController.java` & `AccountsServiceImpl.java`**:
  - Bổ sung `POST /internal/accounts/deposit`: khóa `FOR UPDATE` tài khoản đích, kiểm tra `AccountOperationLog` theo `reference`, kiểm tra tài khoản không `CLOSED`/`FROZEN`, cộng `balance`, trả `AccountBalanceSnapshot`.
  - Bổ sung `POST /internal/accounts/withdraw`: khóa `FOR UPDATE` tài khoản nguồn, kiểm tra quyền sở hữu + `ACTIVE` + `availableBalance >= amount` + `AccountOperationLog`, trừ `balance`, trả `AccountBalanceSnapshot`.
  - Loại bỏ triệt để race condition (kiểm tra số dư qua Feign rồi bắn Kafka bất đồng bộ) của `withdraw`/`deposit`.
- **`AccountSagaServiceImpl.java` & `AccountSagaCommandConsumer.java`**:
  - Lắng nghe `banking.saga.account.command.v1` với `@RetryableTopic` (backoff 1s -> 3s -> 9s -> `-dlt`).
  - Xử lý idempotent 3 loại command:
    1. `RESERVE_FUNDS`: khóa `FOR UPDATE` tài khoản nguồn, kiểm tra `ACTIVE`, cùng `currency`, và `availableBalance >= amount`. Tăng `reservedBalance`, tạo `AccountHold(RESERVED)`. Reply `FUNDS_RESERVED` (hoặc `FUNDS_RESERVE_FAILED`).
    2. `SETTLE_TRANSFER`: nếu `AccountHold` đã `CAPTURED` trả luôn `TRANSFER_SETTLED`. Khóa 2 tài khoản theo thứ tự `accountNumber` tăng dần tránh deadlock; kiểm tra tài khoản đích tồn tại, `ACTIVE`, cùng `currency`. Trừ `balance` & `reservedBalance` nguồn, cộng `balance` đích, chốt `AccountHold(CAPTURED)`. Reply `TRANSFER_SETTLED` (kèm snapshot 2 bên) hoặc `TRANSFER_SETTLE_FAILED`.
    3. `RELEASE_FUNDS`: nếu `AccountHold` đang `RESERVED`, khóa tài khoản nguồn, trừ `reservedBalance` (không âm), đổi trạng thái `RELEASED`. Reply `FUNDS_RELEASED`.
  - Gửi reply về topic `banking.saga.transfer.reply.v1` (key = `transactionReference`).
- **Chuẩn hóa Kafka**: cập nhật `application.yml` và `AccountEventPublisher.java` sang `StringSerializer`/`StringDeserializer` + JSON; bỏ luồng cộng/trừ tiền bất đồng bộ cũ ở `AccountBalanceConsumer.java`.

#### `notification-service`
- **`KafkaErrorHandlingConfig.java`**: bỏ hardcode `"kafka:29092"`, đọc từ `${spring.kafka.bootstrap-servers}`, chuẩn hóa `StringSerializer`/`StringDeserializer`.
- **`NotificationConsumerListener.java` & `application.yml`**: gắn `@RetryableTopic`, parse JSON String, xử lý gửi email đúng cho cả `TRANSFER` (2 bên), `DEPOSIT` (bên nhận), `WITHDRAWAL` (bên rút) khi đối ứng là `BANK_NOW_VAULT`.

---

### Giai đoạn 2: Xây mới microservice `fraud-limit-service` (port `8084`)

- **Cấu trúc project**: Maven Spring Boot `4.1.0`, Java `21`, Spring Cloud `2025.1.2` (`pom.xml`, `Dockerfile`, `application.yml`, `FraudLimitServiceApplication.java`, Eureka Client, Security JWT `jjwt 0.13.0` giống `transaction-service`, DB URL mặc định `${DB_URL:jdbc:mysql://localhost:3307/fraud-limit-db}`).
- **Entities & Repositories**:
  - `AccountLimitPolicy` (`account_limit_policies`): `accountNumber` (unique), `perTransactionLimit` (mặc định `50_000_000`), `dailyLimit` (mặc định `200_000_000`), `maxTxPerWindow` (mặc định `5`), `windowMinutes` (mặc định `5`), `blacklisted` (`false`), `blacklistReason`, `updatedAt`.
  - `DailyLimitUsage` (`daily_limit_usage`): unique `(accountNumber, usageDate)`, `usedAmount`, `txCount`, query có `@Lock(LockModeType.PESSIMISTIC_WRITE)`.
  - `FraudCheckRecord` (`fraud_check_records`): unique `transactionReference`, `accountNumber`, `amount`, `usageDate`, `decision` (`APPROVED`, `REJECTED`, `COMPENSATED`), `reason`, `createdAt`.
  - `ProcessedEvent` (`processed_events`): idempotency cho Kafka consumer.
- **Service & Kafka Consumer (`FraudLimitServiceImpl.java`, `FraudSagaCommandConsumer.java`)**:
  - Lắng nghe `banking.saga.fraud.command.v1` với `@RetryableTopic` -> `-dlt`.
  - `VALIDATE_FRAUD_LIMIT`: kiểm tra idempotent theo `FraudCheckRecord`; kiểm tra lần lượt blacklist -> hạn mức giao dịch -> velocity trong `windowMinutes` -> khóa `DailyLimitUsage` (`FOR UPDATE`) kiểm tra hạn mức ngày. Nếu đạt thì cộng `usedAmount`, tăng `txCount`, lưu `APPROVED`, reply `FRAUD_APPROVED`. Nếu trượt thì lưu `REJECTED` kèm lý do và reply `FRAUD_REJECTED`.
  - `COMPENSATE_DAILY_LIMIT`: nếu `FraudCheckRecord` đang `APPROVED`, khóa `DailyLimitUsage`, trừ `amount` (không âm), giảm `txCount`, chuyển `COMPENSATED`, reply `LIMIT_COMPENSATED`. Nếu đã `COMPENSATED` hoặc không tồn tại vẫn trả `LIMIT_COMPENSATED` (idempotent).
- **REST API (`FraudLimitController.java`, base path `/api/fraud`)**:
  - `GET /api/fraud/policies/{accountNumber}`: xem hạn mức và phần còn lại hôm nay.
  - `PUT /api/fraud/admin/policies/{accountNumber}` (`ADMIN`): chỉnh hạn mức giao dịch/ngày/velocity để demo.
  - `POST /api/fraud/admin/blacklist/{accountNumber}` & `DELETE /api/fraud/admin/blacklist/{accountNumber}` (`ADMIN`): bật/tắt blacklist để demo Reject -> Compensate.
  - `GET /api/fraud/admin/checks/{accountNumber}` (`ADMIN`): xem lịch sử kiểm tra gian lận.

---

### Giai đoạn 3: Transfer Saga Orchestrator, Outbox nâng cấp, Idempotency-Key & Ledger (`transaction-service`)

- **Transactional Outbox**:
  - Sửa `OutboxEvent.java`: thêm `topic` (`nullable = false`) và `lastError` (`length = 1000`).
  - Sửa `OutboxStatus.java`: thêm `FAILED`.
  - Sửa `OutboxEventServiceImpl.java` và `OutboxEventPublisher.java`: dùng `KafkaTemplate<String, String>` gửi `ProducerRecord<String, String>` tới đúng `event.getTopic()`, key `event.getAggregateId()`, value `event.getPayload()` (JSON nguyên bản) kèm header `eventType`. Sau 5 lần retry lỗi chuyển sang `FAILED`.
- **Transaction**:
  - Mở rộng `TransactionStatus`: `PENDING`, `PROCESSING`, `SUCCESS`, `FAILED`, `COMPENSATED`.
  - Thêm `failureReason` và `updatedAt` trên `Transaction`.
- **Idempotency-Key**:
  - Tạo `IdempotencyRecord` (`idempotency_records`: unique `(idempotencyKey, endpoint, ownerEmail)`, `requestHash` SHA-256, `transactionReference`, `statusCode`, `responsePayload`, `createdAt`, `expiresAt`) + `IdempotencyService`.
  - Trùng key + trùng hash -> trả `responsePayload` cũ; trùng key + khác hash -> ném `409 Conflict`.
- **Double-Entry Ledger**:
  - Tạo `LedgerEntry` (`ledger_entries`: `transactionReference`, `accountNumber`, `entryType` `DEBIT`/`CREDIT`, `amount`, `currency`, `balanceAfter`, `createdAt`, unique `(transactionReference, accountNumber, entryType)`) + `LedgerService`.
- **Saga Orchestrator**:
  - Tạo `TransferSaga` (`transfer_sagas`), `TransferSagaState`, `TransferSagaRepository`, `TransferSagaOrchestrator`, `TransferSagaReplyConsumer` (`@RetryableTopic` + `ProcessedEvent`), `SagaTimeoutRecoveryScheduler` (`@Scheduled(fixedDelay = 30000)`).
  - `startTransferSaga`: validate tự chuyển và quyền sở hữu tài khoản nguồn qua `AccountFeignClient`. Trong 1 `@Transactional`: lưu `Transaction(PENDING)`, `TransferSaga(RESERVING_FUNDS)`, `OutboxEvent` (`banking.saga.account.command.v1`, `RESERVE_FUNDS`), và `IdempotencyRecord`. Trả `202 Accepted`.
  - `handleReply`: chuyển trạng thái theo state machine.
    - `TRANSFER_SETTLED`: lưu 2 dòng `LedgerEntry`, cập nhật `Transaction(SUCCESS)` + `TransferSaga(COMPLETED)`, lưu `OutboxEvent` (`banking.transaction.completed.v1`).
    - `FRAUD_REJECTED`: chuyển `COMPENSATING_FUNDS`, phát `ReleaseFundsCommand` qua Outbox.
    - `TRANSFER_SETTLE_FAILED`: chuyển `COMPENSATING_ALL`, phát đồng thời `ReleaseFundsCommand` và `CompensateDailyLimitCommand` qua Outbox.
    - Hoàn tất mọi bước bù trừ (`!fundsReserved && !limitReserved`): chuyển `COMPENSATED`, cập nhật `Transaction(COMPENSATED)`, phát `TransactionFailedEvent` qua Outbox.
  - `SagaTimeoutRecoveryScheduler`: quét Saga treo quá `expiresAt` để tự động kích hoạt bù trừ hoặc đánh dấu `FAILED` (`SAGA_TIMEOUT`).
- **Controller & Service**:
  - `POST /api/transactions/transfer`: nhận thêm `@RequestHeader(value = "Idempotency-Key", required = false)`, gọi `TransferSagaOrchestrator`, trả `202 Accepted`.
  - Thêm `GET /api/transactions/{reference}/saga`.
  - `deposit` và `withdraw`: gọi Feign `/internal/accounts/deposit` và `/internal/accounts/withdraw`, lưu `Transaction(SUCCESS)` + `LedgerEntry` + `OutboxEvent` (`banking.transaction.completed.v1`) trong cùng DB transaction.

---

### Giai đoạn 4: CQRS Event-driven Read Model & Redis Cache (`transaction-service`)

- Thêm `spring-boot-starter-data-redis` vào `transaction-service/pom.xml`, cấu hình Redis & Kafka consumer/producer trong `application.yml`.
- Tạo package `com.transaction_service.cqrs.query`:
  - `AccountStatementView` (`account_statement_view`): index `(accountNumber, occurredAt DESC)`, unique `(transactionReference, accountNumber, direction)`.
  - `DailyAccountSummaryView` (`daily_account_summary_view`): unique `(accountNumber, summaryDate)`, `totalCredit`, `totalDebit`, `transactionCount`, `lastBalance`, `updatedAt`.
  - `ProcessedEvent` (`processed_events`): idempotency chung cho các consumer trong `transaction-service`.
  - `StatementProjectionConsumer`: group riêng `transaction-statement-projection-v1` đọc `banking.transaction.completed.v1` (`@RetryableTopic` + `ProcessedEvent`), tạo 1 hoặc 2 dòng `AccountStatementView` (bỏ qua `BANK_NOW_VAULT`), upsert `DailyAccountSummaryView`, xóa cache Redis summary tương ứng.
  - `StatementQueryService` & `StatementQueryController` (`/api/statements`):
    - `GET /api/statements/{accountNumber}`: lọc theo `from`, `to`, `direction`, `type` + phân trang `Pageable`, kiểm tra chủ tài khoản hoặc `ADMIN`.
    - `GET /api/statements/{accountNumber}/summary`: đọc Redis cache trước (TTL 60s), miss thì tổng hợp từ `daily_account_summary_view` và lưu cache.

---

### Giai đoạn 5: Quản lý DLQ tập trung & Admin Replay API (`transaction-service`)

- Tạo package `com.transaction_service.dlq`:
  - `DeadLetterMessage` (`dead_letter_messages`): `id` (UUID), `originalTopic`, `dltTopic`, `messageKey`, `payload` (`LONGTEXT`), `eventType`, `exceptionClass`, `errorMessage` (`length = 2000`), `status` (`NEW`, `REPLAYED`, `RESOLVED`), `replayCount`, `failedAt`, `replayedAt`, `resolvedAt`.
  - `DeadLetterMessageRepository` & `DlqService`.
  - `DeadLetterConsumer`: lắng nghe toàn bộ topic `-dlt`:
    - `banking.saga.account.command.v1-dlt`
    - `banking.saga.fraud.command.v1-dlt`
    - `banking.saga.transfer.reply.v1-dlt`
    - `banking.transaction.completed.v1-dlt`
    - `banking.user.registered.v1-dlt`
    Đọc các header lỗi chuẩn của Spring Kafka (`KafkaHeaders.DLT_ORIGINAL_TOPIC`, `DLT_EXCEPTION_FQCN`, `DLT_EXCEPTION_MESSAGE`, `eventType`) và lưu vào `dead_letter_messages`.
  - `AdminDlqController` (`/api/admin/dlq`, `@PreAuthorize("hasAuthority('ADMIN')")`):
    - `GET /api/admin/dlq?status=NEW&page=0&size=20`: liệt kê message lỗi.
    - `POST /api/admin/dlq/{id}/replay`: gửi lại `payload` gốc về `originalTopic` kèm `messageKey` và `eventType`, tăng `replayCount`, đặt `status = REPLAYED`.
    - `PATCH /api/admin/dlq/{id}/resolve`: đánh dấu đã xử lý thủ công (`RESOLVED`).

---

### Giai đoạn 6: Gateway, Docker Compose, Unit Tests & README cho CV

- **Gateway (`GatewaySecurityConfig.java`)**:
  - Thêm route `/api/statements/**`, `/api/admin/dlq/**` -> `lb://transaction-service`.
  - Thêm route `/api/fraud/**` -> `lb://fraud-limit-service`.
  - Nâng `RedisRateLimiter` lên `(20, 40, 1)`.
- **Docker Compose**:
  - Thêm `docker-compose/mysql-init/01-create-fraud-db.sql` (`CREATE DATABASE IF NOT EXISTS fraud-limit-db;`) và mount vào `mysql-transaction` để không tốn thêm container MySQL thứ 4.
  - Thêm service `fraud-limit-service` (`8084:8084`), bổ sung biến môi trường Redis & Kafka Consumer cho `transaction-service`, cập nhật `depends_on` của `gateway-service`.
- **Unit Tests (JUnit 5 + Mockito, chạy độc lập không cần Docker)**:
  - `transaction-service`: `TransferSagaOrchestratorTest`, `OutboxEventPublisherTest`, `StatementProjectionConsumerTest`, `DlqServiceTest`.
  - `user-account-service`: `AccountSagaServiceImplTest`.
  - `fraud-limit-service`: `FraudLimitServiceImplTest`.
- **README (`README.md`)**:
  - Rút gọn súc tích, bổ sung sơ đồ Mermaid cho Architecture, Transfer Saga + Compensation, CQRS Read Model, Kafka Retry & DLQ Replay.
  - Bổ sung 5 kịch bản `curl` demo phỏng vấn:
    1. Transfer Saga Happy Path (`202` -> poll `/saga` -> `COMPLETED` + email).
    2. Transfer Saga Compensation (bật blacklist / vượt hạn mức ở `fraud-limit-service` -> hoàn tiền giữ -> `COMPENSATED`).
    3. Idempotency-Key chống gửi trùng (gọi lại cùng key trả kết quả cũ; đổi payload trả `409`).
    4. CQRS Statement & Summary (`GET /api/statements/{accountNumber}` & `/summary` có Redis cache).
    5. DLQ Capture & Replay (gửi message hỏng định dạng -> `-dlt` -> `GET /api/admin/dlq` -> replay).

---

## 5. Kế hoạch kiểm chứng (Verification Plan)

### Automated Tests

```powershell
mvn -f "D:\project personal\bankapp-microservice\banking-microservice\fraud-limit-service\pom.xml" test
mvn -f "D:\project personal\bankapp-microservice\banking-microservice\user-account-service\pom.xml" test
mvn -f "D:\project personal\bankapp-microservice\banking-microservice\transaction-service\pom.xml" test
mvn -f "D:\project personal\bankapp-microservice\banking-microservice\notification-service\pom.xml" test
mvn -f "D:\project personal\bankapp-microservice\banking-microservice\gateway-service\pom.xml" test
```

Tiêu chí đạt: cả 5 service compile không lỗi, 100% unit test pass, không có emoji trong mã nguồn hay log.

### Manual Verification
1. Khởi chạy hệ thống bằng Docker Compose:
   ```powershell
   docker compose -f "D:\project personal\bankapp-microservice\banking-microservice\docker-compose\docker-compose.yml" up -d --build
   ```
2. Kiểm tra Eureka Dashboard (`http://localhost:8761`) đủ 5 client ở trạng thái `UP` (`GATEWAY-SERVICE`, `USER-ACCOUNT-SERVICE`, `TRANSACTION-SERVICE`, `NOTIFICATION-SERVICE`, `FRAUD-LIMIT-SERVICE`).
3. Kiểm tra Kafka UI (`http://localhost:8090`) có đủ các topic Saga, domain event và `-retry-*` / `-dlt`.
4. Chạy 5 kịch bản `curl` demo trong `README.md`.

---

## 6. Rủi ro & Lưu ý kỹ thuật

- **Jackson 3 trên Spring Boot 4.1.0**: Spring Boot 4 auto-configure `tools.jackson.databind.json.JsonMapper` thay cho `com.fasterxml.jackson.databind.ObjectMapper`. Khi triển khai cần kiểm tra và dùng thống nhất 1 loại JSON mapper trong cả 4 service dùng Kafka để tránh `NoSuchBeanDefinitionException`.
- **Volume MySQL cũ ở Docker Compose**: nếu `mysql-transaction` đã có sẵn volume `mysql-transaction-data`, script trong `/docker-entrypoint-initdb.d/` chỉ chạy khi tạo volume mới. Cần tạo database `fraud-limit-db` thủ công một lần hoặc chạy `docker compose down -v` khi khởi động lại từ đầu.
- **Thư mục `kubernetes/`**: không nằm trong phạm vi đợt nâng cấp này.
