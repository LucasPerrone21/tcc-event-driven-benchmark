# Guia de Testes com Kubernetes (K3s)

Este diretório contém os manifestos Kubernetes para executar o **Cenário 2 (Com K3s)**, permitindo escalar horizontalmente os microsserviços (`ingest-service` e `persistence-service`) em múltiplas réplicas.

## Arquitetura no K3s
- **Namespace:** `tcc`
- **Infraestrutura base (`k8s/base/`):**
  - `mosquitto` exposto na porta `31883` (`NodePort`)
  - `influxdb` exposto na porta `30086` (`NodePort`)
  - `grafana` exposto na porta `30300` (`NodePort`)
  - `postgres` interno (`postgres:5432`)
- **Brokers (`k8s/brokers/`):** `redis.yaml`, `rabbitmq.yaml`, `kafka.yaml` (cada um define o `ConfigMap` `event-bus-config` correspondente e cria o tópico Kafka com `3` partições).
- **Microsserviços (`k8s/services/`):** sobem com `replicas: 1` e **HPA (`HorizontalPodAutoscaler`)** configurado em `hpa.yaml` para escalar automaticamente de **1 até 4 réplicas** quando a CPU média ultrapassar **60%** (o K3s já inclui o `metrics-server` nativamente). O `ingest-service` usa MQTT v5 Shared Subscription (`$share/ingest-group/sensors/+/telemetry`) para dividir a carga entre as réplicas sem duplicar eventos.

---

## Passo a Passo (para iniciantes)

### 1. Construir e importar as imagens locais no K3s
No diretório raiz do projeto:

```bash
docker build -t tcc-ingest-service:local -f services/ingest-service/Dockerfile .
docker build -t tcc-persistence-service:local -f services/persistence-service/Dockerfile .
```

Se estiver usando **K3s** (ex.: no Raspberry Pi / Linux), importe as imagens para o containerd do K3s:
```bash
docker save tcc-ingest-service:local | sudo k3s ctr images import -
docker save tcc-persistence-service:local | sudo k3s ctr images import -
```
*(No Kubernetes do Docker Desktop no Windows, o próprio Docker já compartilha as imagens locais — não precisa do `docker save`.)*

### 2. Subir a infraestrutura base e o broker escolhido
```bash
# 1) Infraestrutura base (Mosquitto, Postgres, InfluxDB, Grafana)
kubectl apply -f k8s/base/

# 2) Escolha UM broker (redis, rabbitmq ou kafka)
kubectl apply -f k8s/brokers/redis.yaml

# 3) Microsserviços (sobe 2 réplicas de cada)
kubectl apply -f k8s/services/
```

Verifique se todos os Pods ficaram `Running`:
```bash
kubectl get pods -n tcc
```

### 3. Acompanhar o Auto-Scaling (HPA) durante os testes
O `kubectl apply -f k8s/services/` já ativa o `HorizontalPodAutoscaler` (`hpa.yaml`). Durante o teste de carga, acompanhe as réplicas subindo automaticamente:
```bash
kubectl get hpa -n tcc -w
```
*(Se quiser forçar manualmente uma quantidade fixa em algum teste, use `kubectl scale deployment/ingest-service deployment/persistence-service -n tcc --replicas=3`.)*

### 4. Rodar o Benchmark apontando para os NodePorts do K3s
No seu PC (substitua `localhost` pelo IP do Raspberry Pi se o K3s estiver no Pi):
```powershell
cd benchmark
npm run benchmark -- --driver redis --sensors 1000 --connections 30 --qos 0 --rate 3000 --duration 60 --mqtt-url mqtt://localhost:31883 --influx-url http://localhost:30086
```

E acesse o Grafana em `http://localhost:30300` (ou `http://<IP_DO_PI>:30300`).

### 5. Trocar de broker no K3s
Remova o broker anterior e aplique o novo, reiniciando os microsserviços para lerem o novo `ConfigMap`:
```bash
kubectl delete -f k8s/brokers/redis.yaml
kubectl apply -f k8s/brokers/rabbitmq.yaml
kubectl rollout restart deployment/ingest-service deployment/persistence-service -n tcc
```

Para limpar tudo:
```bash
kubectl delete namespace tcc
```
