# Banking Microservices

![Java](https://img.shields.io/badge/Java-21-007396?style=flat&logo=openjdk&logoColor=white)
![Spring Boot](https://img.shields.io/badge/Spring_Boot-4.1.0-6DB33F?style=flat&logo=springboot&logoColor=white)
![Spring Cloud](https://img.shields.io/badge/Spring_Cloud-2025.1.2-6DB33F?style=flat&logo=spring&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache_Kafka-3.8-231F20?style=flat&logo=apachekafka&logoColor=white)
![MySQL](https://img.shields.io/badge/MySQL-8.0-4479A1?style=flat&logo=mysql&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-7-DC382D?style=flat&logo=redis&logoColor=white)
![Docker & Kubernetes](https://img.shields.io/badge/Docker_%26_K8s-Ready-2496ED?style=flat&logo=docker&logoColor=white)
![GitHub Actions](https://img.shields.io/badge/GitHub_Actions-CI%2FCD-2088FF?style=flat&logo=githubactions&logoColor=white)

Backend ngân hàng số phân tán gồm 6 microservice chạy trên Java 21, Spring Boot 4.1.0, Spring Cloud 2025.1.2, MySQL 8, Redis 7 và Apache Kafka 3.8. Dự án tập trung vào tính toàn vẹn giao dịch tài chính, chịu lỗi bất đồng bộ và quy trình vận hành CI/CD thực tế.

## Điểm nổi bật kỹ thuật

| Bài toán thực tế | Giải pháp triển khai |
| --- | --- |
| Chống giao dịch trùng & giả mạo payload | `Idempotency-Key` (băm SHA-256 request, TTL 24 giờ, trả `409 Conflict` nếu cùng key nhưng khác dữ liệu) |
| Chống race condition khi rút/chuyển tiền | Pessimistic Lock (`SELECT ... FOR UPDATE`), giữ tiền tạm bằng `AccountHold`, khóa 2 tài khoản theo thứ tự tăng dần tránh deadlock |
| Giao dịch đa service lỗi giữa chừng | Transfer Saga Orchestration (`Reserve Funds -> Fraud/Limit Check -> Settle`) kèm Compensation (`Release Hold + Hoàn hạn mức ngày`) và Timeout Recovery |
| Tránh mất event giữa DB và Kafka | Transactional Outbox (`PENDING -> SENT \| FAILED`, `StringSerializer` + UTF-8 JSON) và Double-Entry Ledger (`DEBIT`/`CREDIT`) |
| Đọc sao kê và thống kê nhanh | CQRS Read Model (`account_statement_view`, `daily_account_summary_view`) kết hợp Redis Cache (TTL 60s, tự evict khi projection cập nhật) |
| Không làm rơi message lỗi | Kafka `@RetryableTopic` (1s -> 3s -> 9s) đẩy sang `*-dlt`, thu thập vào bảng `dead_letter_messages` kèm Admin Replay API |

## Danh sách Services

| Service | Port | Trách nhiệm chính | Database |
| --- | --- | --- | --- |
| `gateway-service` | `8080` | JWT filter, routing, Redis Rate Limiter (20 rps, burst 40), Resilience4j Circuit Breaker | Redis (`6379`) |
| `discovery-service` | `8761` | Netflix Eureka Server (service discovery) | - |
| `user-account-service` | `8081` | Auth, JWT, tài khoản, `AccountHold`, Pessimistic Lock, Saga participant | `users-account-db` |
| `transaction-service` | `8082` | Transfer Saga Orchestrator, Outbox, Idempotency, Ledger, CQRS Query, DLQ Admin | `transaction-db` |
| `notification-service` | `8083` | Gửi email bất đồng bộ (đăng ký, chuyển tiền, nạp/rút) | `notification-db` |
| `fraud-limit-service` | `8084` | Hạn mức giao dịch/ngày (có hoàn), kiểm soát tần suất (velocity), blacklist tài khoản | `fraud-limit-db` |
| `kafka-ui` | `8090` | Theo dõi topic, message, consumer group và các hàng đợi `*-dlt` | - |

## Kiến trúc tổng thể

```mermaid
flowchart LR
    Client["Client"] -->|"REST + JWT + Idempotency-Key"| GW["gateway-service :8080"]
    GW --> UA["user-account-service :8081"]
    GW --> TX["transaction-service :8082"]
    GW --> FL["fraud-limit-service :8084"]
    TX -->|"Lệnh qua Outbox"| K[("Apache Kafka :9092")]
    K -->|"Reserve / Settle / Release"| UA
    K -->|"Kiểm tra / Hoàn hạn mức"| FL
    UA -->|"Saga Reply"| K
    FL -->|"Saga Reply"| K
    K -->|"Saga Reply"| TX
    TX -->|"TransactionCompletedEvent"| K
    K -->|"Projection Consumer"| CQRS["CQRS Views + Redis Cache"]
    K -->|"Email Event"| NF["notification-service :8083"]
    K -->|"*-dlt topics"| DLQ["DLQ Collector & Replay API"]
```

## Các luồng xử lý cốt lõi

### 1. Transfer Saga & Bù trừ (Compensation)

```mermaid
stateDiagram-v2
    [*] --> INITIATED
    INITIATED --> RESERVING_FUNDS: Outbox ReserveFundsCommand
    RESERVING_FUNDS --> CHECKING_FRAUD: FUNDS_RESERVED
    RESERVING_FUNDS --> FAILED: FUNDS_RESERVE_FAILED
    CHECKING_FRAUD --> SETTLING_TRANSFER: FRAUD_APPROVED
    CHECKING_FRAUD --> COMPENSATING_FUNDS: FRAUD_REJECTED
    SETTLING_TRANSFER --> COMPLETED: TRANSFER_SETTLED
    SETTLING_TRANSFER --> COMPENSATING_ALL: TRANSFER_SETTLE_FAILED
    COMPENSATING_FUNDS --> COMPENSATED: FUNDS_RELEASED
    COMPENSATING_ALL --> COMPENSATED: FUNDS_RELEASED + LIMIT_COMPENSATED
    COMPLETED --> [*]
    COMPENSATED --> [*]
    FAILED --> [*]
```

### 2. CQRS Read Model & Redis Cache

```mermaid
flowchart LR
    TX["transaction-service Command"] -->|"Outbox"| K["banking.transaction.completed.v1"]
    K -->|"group: transaction-statement-projection-v1"| C["StatementProjectionConsumer"]
    C -->|"Insert"| SV["account_statement_view"]
    C -->|"Upsert (FOR UPDATE)"| DV["daily_account_summary_view"]
    C -->|"Evict key"| R["Redis statement:summary:*"]
    Client["GET /api/statements/{acc}/summary"] --> Q["StatementQueryService"]
    Q -->|"Cache HIT (TTL 60s)"| R
    Q -->|"Cache MISS"| DV
```

### 3. Kafka Retry & DLQ Replay

```mermaid
flowchart LR
    P["Producer"] --> T["Main Topic"]
    T --> C["@RetryableTopic Consumer"]
    C -->|"Thử lại 1 -> 4 (1s, 3s, 9s)"| R["*-retry-* Topics"]
    R -->|"Hết lượt"| DLT["*-dlt Topic"]
    DLT --> DC["DeadLetterConsumer"]
    DC --> DB["dead_letter_messages"]
    Admin["POST /api/admin/dlq/{id}/replay"] --> DB
    Admin -->|"Gửi lại payload gốc"| T
```

### Danh sách Kafka Topics

Toàn bộ message dùng `StringSerializer` / `StringDeserializer` truyền payload UTF-8 JSON kèm header `eventType`.

| Topic | Mục đích |
| --- | --- |
| `banking.saga.account.command.v1` | `RESERVE_FUNDS`, `SETTLE_TRANSFER`, `RELEASE_FUNDS` |
| `banking.saga.fraud.command.v1` | `VALIDATE_FRAUD_LIMIT`, `COMPENSATE_DAILY_LIMIT` |
| `banking.saga.transfer.reply.v1` | Phản hồi từ `user-account-service` và `fraud-limit-service` về Orchestrator |
| `banking.transaction.completed.v1` | Dùng chung cho CQRS Projection và `notification-service` |
| `banking.transaction.failed.v1` | Sự kiện giao dịch thất bại hoặc đã bù trừ |
| `banking.user.registered.v1` | Sự kiện gửi email chào mừng khi đăng ký |
| `*-dlt` | Các topic Dead-Letter thu thập vào bảng `dead_letter_messages` |

## CI/CD & Kiểm soát chất lượng (GitHub Actions)

Pipeline CI/CD tự động hóa các cổng kiểm tra trước khi merge và phát hành:

- **CI theo thay đổi (`ci.yml`)**: Dùng `paths-filter` cho cả 6 service trên PR, tách job không DB (`discovery-service`, `gateway-service`) và job có `mysql:8.0` + `redis:7-alpine` (4 service còn lại), xuất báo cáo Surefire và kiểm tra cấu hình `docker-compose` cùng Kubernetes (`kubeconform`).
- **Docker Build & Quét lỗ hổng (`docker-build.yml`, `security.yml`)**: Build image đa tầng có tách cache Buildx theo service, quét lỗ hổng bằng Trivy (chặn lỗi `CRITICAL`, xuất SARIF) và quét lộ secret bằng Gitleaks.
- **Smoke Test toàn hệ thống (`smoke-test.yml`)**: Dựng full stack Docker Compose, chờ `/actuator/health` trả `UP` và kiểm tra luồng đăng ký/đăng nhập qua Gateway.
- **Tự động cập nhật & Publish (`dependabot.yml`, `publish-images.yml`)**: Dependabot mở PR hàng tuần cho `github-actions`, `maven`, `docker`; khi tạo tag `v*.*.*`, pipeline chạy CI rồi build và đẩy image cả 6 service lên Docker Hub.

## Chạy dự án nhanh

### Docker Compose

1. Sao chép file biến môi trường và điền giá trị thực tế:
   ```bash
   cp docker-compose/.env.example docker-compose/.env
   ```
2. Build và khởi chạy toàn bộ hệ thống:
   ```bash
   docker compose -f docker-compose/docker-compose.yml up -d --build
   ```
3. Kiểm tra các điểm truy cập:
   - Eureka Dashboard: `http://localhost:8761` (5 client `UP`: `GATEWAY-SERVICE`, `USER-ACCOUNT-SERVICE`, `TRANSACTION-SERVICE`, `NOTIFICATION-SERVICE`, `FRAUD-LIMIT-SERVICE`)
   - Kafka UI: `http://localhost:8090`
   - Gateway API: `http://localhost:8080`

> Lưu ý: `docker-compose/mysql-init/01-create-fraud-db.sql` chỉ chạy khi volume `mysql-transaction-data` được tạo mới. Nếu dùng lại volume cũ, hãy tạo thủ công database `fraud-limit-db` hoặc chạy `docker compose down -v`.

### Kubernetes (Kustomize)

Áp dụng cấu hình trong thư mục `kubernetes/`:

```bash
kubectl apply -k kubernetes/
```

Xem hướng dẫn chi tiết (tạo Secret, load image local, port-forward) tại [kubernetes/README.md](kubernetes/README.md).

## Kịch bản Demo nhanh (curl)

Thiết lập biến môi trường sau khi đăng nhập qua `POST /api/auth/login`:

```bash
export GW="http://localhost:8080"
export USER_TOKEN="<jwt-user-token>"
export ADMIN_TOKEN="<jwt-admin-token>"
export FROM_ACC="<10-digit-source-account>"
export TO_ACC="<10-digit-dest-account>"
```

### 1. Transfer Saga thành công (`202 Accepted` -> `COMPLETED`)

```bash
curl -i -X POST "$GW/api/transactions/transfer" \
  -H "Authorization: Bearer $USER_TOKEN" \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: demo-happy-001" \
  -H "banknow-correlation-id: corr-happy-001" \
  -d "{\"fromAccountNumber\":\"$FROM_ACC\",\"toAccountNumber\":\"$TO_ACC\",\"amount\":100000,\"description\":\"Saga happy path\"}"

# Kiểm tra trạng thái Saga bằng mã reference trả về
curl -s "$GW/api/transactions/<REFERENCE>/saga" \
  -H "Authorization: Bearer $USER_TOKEN"
```

### 2. Transfer Saga bù trừ khi tài khoản bị Blacklist (`COMPENSATED`)

```bash
curl -X POST "$GW/api/fraud/admin/blacklist/$FROM_ACC" \
  -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"reason":"Suspicious activity demo"}'

curl -i -X POST "$GW/api/transactions/transfer" \
  -H "Authorization: Bearer $USER_TOKEN" \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: demo-comp-001" \
  -d "{\"fromAccountNumber\":\"$FROM_ACC\",\"toAccountNumber\":\"$TO_ACC\",\"amount\":50000,\"description\":\"Saga compensate\"}"

# Kết quả kỳ vọng: sagaState là COMPENSATED (tiền tạm giữ đã được giải phóng)
curl -s "$GW/api/transactions/<REFERENCE>/saga" \
  -H "Authorization: Bearer $USER_TOKEN"

# Gỡ blacklist sau khi test
curl -X DELETE "$GW/api/fraud/admin/blacklist/$FROM_ACC" \
  -H "Authorization: Bearer $ADMIN_TOKEN"
```

### 3. Bảo vệ trùng giao dịch với `Idempotency-Key` (replay `202` & `409 Conflict`)

```bash
# Cùng key + cùng payload -> trả lại response 202 cũ và cùng reference
curl -i -X POST "$GW/api/transactions/transfer" \
  -H "Authorization: Bearer $USER_TOKEN" \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: demo-happy-001" \
  -d "{\"fromAccountNumber\":\"$FROM_ACC\",\"toAccountNumber\":\"$TO_ACC\",\"amount\":100000,\"description\":\"Saga happy path\"}"

# Cùng key + khác số tiền -> trả về 409 Conflict
curl -i -X POST "$GW/api/transactions/transfer" \
  -H "Authorization: Bearer $USER_TOKEN" \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: demo-happy-001" \
  -d "{\"fromAccountNumber\":\"$FROM_ACC\",\"toAccountNumber\":\"$TO_ACC\",\"amount\":999999,\"description\":\"Tampered\"}"
```

### 4. Truy vấn sao kê CQRS & tổng hợp có Redis Cache

```bash
curl -s "$GW/api/statements/$FROM_ACC?direction=DEBIT&page=0&size=10" \
  -H "Authorization: Bearer $USER_TOKEN"

# Lần đầu nạp vào Redis (TTL 60s), các lần sau đọc từ cache
curl -s "$GW/api/statements/$FROM_ACC/summary" \
  -H "Authorization: Bearer $USER_TOKEN"
```

### 5. Đẩy message lỗi sang DLQ và Replay qua Admin API

```bash
# Gửi JSON lỗi để kích hoạt retry -> banking.transaction.completed.v1-dlt
echo '{invalid-json' | docker exec -i kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka:29092 \
  --topic banking.transaction.completed.v1

# Xem danh sách message lỗi ở trạng thái NEW
curl -s "$GW/api/admin/dlq?status=NEW&page=0&size=20" \
  -H "Authorization: Bearer $ADMIN_TOKEN"

# Replay hoặc đánh dấu đã xử lý message
curl -X POST "$GW/api/admin/dlq/<DLQ_ID>/replay" \
  -H "Authorization: Bearer $ADMIN_TOKEN"

curl -X PATCH "$GW/api/admin/dlq/<DLQ_ID>/resolve" \
  -H "Authorization: Bearer $ADMIN_TOKEN"
```

## Chạy Unit Test

```powershell
mvn -f fraud-limit-service/pom.xml test
mvn -f user-account-service/pom.xml test -Dtest=!UserAccountServiceServiceApplicationTests
mvn -f transaction-service/pom.xml test -Dtest=!TransactionServiceApplicationTests
mvn -f notification-service/pom.xml test -Dtest=!NotificationServiceApplicationTests
mvn -f gateway-service/pom.xml test -Dtest=!GatewayServiceApplicationTests
```
