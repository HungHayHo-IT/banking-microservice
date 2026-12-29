# Trien khai Kubernetes tren may ca nhan (Kustomize)

Cau hinh gom 1 MySQL dung chung 4 database, Redis, Kafka (KRaft, 3 partitions), Kafka UI va 6 Spring Boot service trong namespace `banking`.

## Yeu cau

- Docker Desktop Kubernetes, Minikube hoac Kind.
- Cap it nhat ~6 GB RAM cho Kubernetes cluster.

## 1. Build Docker image local

Chay tu thu muc `banking-microservice/`:

```powershell
docker build -t banking-discovery-service:local ./discovery-service
docker build -t banking-user-account-service:local ./user-account-service
docker build -t banking-transaction-service:local ./transaction-service
docker build -t banking-notification-service:local ./notification-service
docker build -t banking-fraud-limit-service:local ./fraud-limit-service
docker build -t banking-gateway-service:local ./gateway-service
```

Neu dung Minikube hoac Kind thi nap image vao cluster (Docker Desktop dung chung daemon nen bo qua):

```powershell
# Minikube
minikube image load banking-discovery-service:local banking-user-account-service:local banking-transaction-service:local banking-notification-service:local banking-fraud-limit-service:local banking-gateway-service:local

# Kind (lap lai cho tung image)
kind load docker-image banking-discovery-service:local
```

## 2. Tao Secret

File `secret.yaml` da duoc `.gitignore` chan de tranh lo thong tin nhay cam.

```powershell
Copy-Item kubernetes/secret.example.yaml kubernetes/secret.yaml
# Sua cac gia tri that trong kubernetes/secret.yaml

kubectl apply -f kubernetes/namespace.yaml
kubectl apply -f kubernetes/secret.yaml
```

## 3. Deploy

```powershell
kubectl apply -k kubernetes/
kubectl -n banking get pods -w
```

## 4. Truy cap dich vu

- Gateway API: `http://localhost:30080` (hoac `kubectl -n banking port-forward svc/gateway-service 8080:8080`)
- Eureka Dashboard: `kubectl -n banking port-forward svc/discovery-service 8761:8761`
- Kafka UI: `kubectl -n banking port-forward svc/kafka-ui 8090:8080`

## 5. Xoa

```powershell
kubectl delete -k kubernetes/
```

Luu y: PVC cua `mysql` va `kafka` se duoc giu lai. Neu muon reset sach du lieu DB va Kafka:

```powershell
kubectl -n banking delete pvc --all
```
