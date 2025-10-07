# Spring Boot Resilience Reactive - Sistema de Estudos

Este projeto implementa um sistema Spring Boot reativo com padrões de resiliência para estudar e testar:

- **RateLimiter** → Limita requisições por tempo (req/s)
- **CircuitBreaker** → Evita chamadas para serviços que estão falhando
- **Bulkhead** → Isola recursos (máximo de chamadas simultâneas)
- **Retry** → Tenta novamente em caso de erro transitório
- **WebFlux** → Programação reativa com backpressure
- **Kafka Reativo** → Processamento de mensagens de alto volume
- **MongoDB Reativo** → Persistência não-bloqueante

## 🎯 Objetivo

O sistema foi projetado para lidar com:
- **9 milhões de mensagens** no Kafka
- **10 mil requisições HTTP** simultâneas
- Padrões de resiliência aplicados em produção
- Monitoramento e métricas em tempo real

## 🏗️ Arquitetura

```
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   HTTP Client   │    │      Kafka      │    │   Monitoring    │
│                 │    │                 │    │                 │
│ • Rate Limiter  │    │ • Reactive      │    │ • Prometheus    │
│ • Circuit Break │    │ • Backpressure  │    │ • Grafana       │
│ • Retry         │────▶ • Parallel      │    │ • Actuator      │
└─────────────────┘    │   Processing    │    └─────────────────┘
                       └─────────────────┘
                                │
                                ▼
┌─────────────────┐    ┌─────────────────┐
│   Spring Boot   │    │    MongoDB      │
│   Application   │    │                 │
│                 │    │ • Reactive      │
│ • WebFlux       │────▶ • Optimized     │
│ • Resilience4j  │    │ • Indexed       │
│ • Reactive      │    │ • Batching      │
└─────────────────┘    └─────────────────┘
```

## 🚀 Como Executar

### 1. Pré-requisitos

- **Java 17+**
- **Maven 3.8+**
- **Docker & Docker Compose**
- **8GB RAM** (recomendado para teste completo)

### 2. Subir a Infraestrutura

```bash
# Clone o projeto
git clone <repository-url>
cd spring-resilience-reactive

# Suba os serviços (Kafka, MongoDB, Monitoring)
docker-compose up -d

# Aguarde todos os serviços estarem prontos (2-3 minutos)
docker-compose logs -f
```

### 3. Executar a Aplicação

```bash
# Compile e execute
mvn spring-boot:run

# Ou usando Maven wrapper
./mvnw spring-boot:run
```

### 4. Testar o Sistema

```bash
# Tornar scripts executáveis
chmod +x test-resilience.sh load-test.sh

# Teste básico dos padrões
./test-resilience.sh

# Teste de carga alta (opcional)
./load-test.sh
```

## 📊 Interfaces Disponíveis

| Serviço | URL | Credenciais | Descrição |
|---------|-----|-------------|-----------|
| **Aplicação** | http://localhost:8080 | - | API REST principal |
| **Actuator** | http://localhost:8080/actuator | - | Métricas da aplicação |
| **Kafka UI** | http://localhost:8085 | - | Interface visual do Kafka |
| **MongoDB Express** | http://localhost:8081 | admin/admin123 | Interface web do MongoDB |
| **Prometheus** | http://localhost:9090 | - | Métricas e alertas |
| **Grafana** | http://localhost:3000 | admin/admin123 | Dashboards visuais |

## 🔧 Configurações Importantes

### Rate Limiter
```yaml
# application.yml
resilience4j:
  ratelimiter:
    instances:
      httpApi:
        limit-for-period: 1000      # 1000 req/s
        limit-refresh-period: 1s
        timeout-duration: 2s
```

### Circuit Breaker
```yaml
resilience4j:
  circuitbreaker:
    instances:
      messageProcessor:
        failure-rate-threshold: 50   # 50% taxa de falha
        wait-duration-in-open-state: 10s
        ring-buffer-size-in-closed-state: 100
```

### Kafka (Alto Volume)
```yaml
spring:
  kafka:
    consumer:
      max-poll-records: 5000        # 5000 registros por poll
      fetch-min-size: 1048576       # 1MB mínimo
      session-timeout: 30000ms      # 30s timeout
```

### MongoDB (Otimizado)
```yaml
app:
  mongodb:
    connection:
      pool-size: 50                 # Pool de 50 conexões
    batch:
      size: 1000                    # Inserções em batch
```

## 🧪 Testando os Padrões

### 1. Rate Limiter
```bash
# Enviar 100 requisições rapidamente
for i in {1..100}; do
  curl -X POST http://localhost:8080/api/messages \
    -H "Content-Type: application/json" \
    -d '{"content": "Rate test '$i'"}' &
done
```

### 2. Circuit Breaker
```bash
# Enviar mensagens com erro para forçar abertura
for i in {1..20}; do
  curl -X POST http://localhost:8080/api/messages \
    -H "Content-Type: application/json" \
    -d '{"content": "ERROR test '$i'"}' 
done
```

### 3. Kafka Reativo
```bash
# Enviar mensagens para Kafka
echo "Test message" | docker exec -i kafka kafka-console-producer \
  --broker-list localhost:29092 \
  --topic resilience-messages
```

### 4. Verificar Resultados
```bash
# Contar mensagens processadas
curl http://localhost:8080/api/messages/count/PROCESSED

# Contar mensagens falhadas
curl http://localhost:8080/api/messages/count/FAILED

# Listar mensagens de hoje
curl http://localhost:8080/api/messages/today
```

## 📈 Monitoramento

### Métricas Importantes

1. **Circuit Breaker**
   - Estado atual (CLOSED, OPEN, HALF_OPEN)
   - Taxa de falhas
   - Número de chamadas

2. **Rate Limiter**
   - Permissões disponíveis
   - Threads aguardando
   - Taxa atual

3. **Kafka Consumer**
   - Lag por partição
   - Throughput (mensagens/segundo)
   - Erros de processamento

4. **MongoDB**
   - Conexões ativas
   - Operações por segundo
   - Tempo de resposta

### Queries Prometheus Úteis

```promql
# Taxa de requisições HTTP
rate(http_server_requests_seconds_count[1m])

# Uso de memória JVM
jvm_memory_used_bytes / jvm_memory_max_bytes

# Mensagens Kafka processadas
rate(kafka_consumer_records_consumed_total[1m])

# Estado do Circuit Breaker
resilience4j_circuitbreaker_state
```

## 🐛 Troubleshooting

### Problemas Comuns

1. **OutOfMemoryError**
   ```bash
   # Aumente heap da JVM
   export JAVA_OPTS="-Xmx4g -Xms2g"
   mvn spring-boot:run
   ```

2. **Kafka Connection Failed**
   ```bash
   # Verifique se o Kafka está rodando
   docker-compose logs kafka

   # Recrie o container se necessário
   docker-compose down
   docker-compose up -d kafka
   ```

3. **MongoDB Connection Issues**
   ```bash
   # Reinicie o MongoDB
   docker-compose restart mongodb

   # Verifique logs
   docker-compose logs mongodb
   ```

4. **Rate Limiter muito restritivo**
   ```yaml
   # Ajuste no application.yml
   resilience4j:
     ratelimiter:
       instances:
         httpApi:
           limit-for-period: 2000  # Aumentar limite
   ```

## 🧑‍💻 Estrutura do Código

```
src/main/java/com/example/resilience/
├── SpringResilienceReactiveApplication.java    # Aplicação principal
├── config/
│   ├── KafkaConfig.java                       # Configuração Kafka reativo
│   ├── MongoConfig.java                       # Configuração MongoDB
│   └── ResilienceConfig.java                  # Padrões de resiliência
├── controller/
│   └── MessageController.java                 # API REST com padrões
├── service/
│   └── MessageService.java                    # Lógica de negócio
├── kafka/
│   └── ReactiveKafkaConsumerService.java      # Consumer reativo
├── model/
│   └── Message.java                           # Modelo de dados
└── repository/
    └── MessageRepository.java                 # Repository reativo
```

## 📚 Conceitos Estudados

### WebFlux + Backpressure
- Processamento não-bloqueante
- Controle automático de fluxo
- Paralelização reativa

### Resilience4j
- **Circuit Breaker**: Falha rápida quando serviço está indisponível
- **Rate Limiter**: Controla taxa de chamadas
- **Bulkhead**: Isola recursos para evitar cascata de falhas
- **Retry**: Repetição inteligente para falhas transitórias

### Kafka Reativo
- Consumer não-bloqueante
- Commit manual para confiabilidade
- Processamento em paralelo
- Backpressure automático

### MongoDB Reativo
- Operações assíncronas
- Pool de conexões otimizado
- Inserções em batch
- Índices para performance

## 🚀 Próximos Passos

1. **Adicionar Tracing Distribuído** (Zipkin/Jaeger)
2. **Implementar Cache Reativo** (Redis)
3. **Adicionar Testes de Carga Automatizados** (JMeter)
4. **Implementar Health Checks Customizados**
5. **Adicionar Alertas no Grafana**

## 📄 Licença

Este projeto é para fins educacionais. Use livremente para estudar padrões de resiliência e programação reativa.

---

**Desenvolvido para estudos de Spring Boot Reactive, Kafka e Padrões de Resiliência** 🎓
