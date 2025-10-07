#!/bin/bash

# Script para testar o sistema de resiliência
# Envia mensagens para Kafka e faz requisições HTTP para testar os padrões

echo "=== TESTE DO SISTEMA DE RESILIÊNCIA ==="
echo "Testando Rate Limiter, Circuit Breaker, Bulkhead, Retry e WebFlux com backpressure"
echo

# Configurações
KAFKA_TOPIC="resilience-messages"
APP_URL="http://localhost:8080/api/messages"
KAFKA_UI_URL="http://localhost:8085"

# Função para enviar mensagens para Kafka
send_kafka_messages() {
    echo "1. Enviando mensagens para Kafka..."

    # Envia 1000 mensagens para testar o consumer reativo
    for i in {1..1000}; do
        echo "Mensagem de teste $i - $(date)" | docker exec -i kafka kafka-console-producer \
            --broker-list localhost:29092 \
            --topic $KAFKA_TOPIC

        # Pequena pausa para não sobrecarregar
        if [ $((i % 100)) -eq 0 ]; then
            echo "  -> Enviadas $i mensagens"
            sleep 1
        fi
    done

    echo "✓ 1000 mensagens enviadas para Kafka"
    echo
}

# Função para testar Rate Limiter com requisições HTTP
test_rate_limiter() {
    echo "2. Testando Rate Limiter (10000 req/s)..."

    # Envia 100 requisições rapidamente para testar rate limiting
    for i in {1..100}; do
        curl -s -X POST $APP_URL \
            -H "Content-Type: application/json" \
            -d "{\"content\": \"Rate Limiter Test $i\"}" \
            > /dev/null &

        if [ $((i % 10)) -eq 0 ]; then
            echo "  -> Enviadas $i requisições HTTP"
        fi
    done

    wait # Aguarda todas as requisições
    echo "✓ Teste de Rate Limiter concluído"
    echo
}

# Função para testar Circuit Breaker
test_circuit_breaker() {
    echo "3. Testando Circuit Breaker..."

    # Envia mensagens com erro para forçar abertura do circuit
    for i in {1..20}; do
        curl -s -X POST $APP_URL \
            -H "Content-Type: application/json" \
            -d "{\"content\": \"ERROR Circuit Breaker Test $i\"}" \
            > /dev/null
    done

    echo "  -> Enviadas 20 mensagens de erro"

    # Aguarda um pouco e testa se circuit está aberto
    sleep 2

    response=$(curl -s -X POST $APP_URL \
        -H "Content-Type: application/json" \
        -d "{\"content\": \"Test after circuit open\"}")

    echo "  -> Resposta após circuit aberto: $response"
    echo "✓ Teste de Circuit Breaker concluído"
    echo
}

# Função para testar processamento de alto volume
test_high_volume() {
    echo "4. Testando processamento de alto volume..."

    # Envia muitas mensagens para testar backpressure
    echo "  -> Enviando 5000 mensagens para testar backpressure..."

    for i in {1..5000}; do
        echo "High volume message $i" | docker exec -i kafka kafka-console-producer \
            --broker-list localhost:29092 \
            --topic $KAFKA_TOPIC \
            > /dev/null 2>&1

        if [ $((i % 1000)) -eq 0 ]; then
            echo "    -> Enviadas $i mensagens de alto volume"
        fi
    done

    echo "✓ Teste de alto volume concluído"
    echo
}

# Função para verificar status do sistema
check_system_status() {
    echo "5. Verificando status do sistema..."

    # Health check
    health=$(curl -s $APP_URL/health)
    echo "  -> Health Check: $health"

    # Contagem de mensagens processadas
    processed=$(curl -s $APP_URL/count/PROCESSED)
    echo "  -> Mensagens processadas: $processed"

    # Contagem de mensagens falhadas
    failed=$(curl -s $APP_URL/count/FAILED)
    echo "  -> Mensagens falhadas: $failed"

    echo "✓ Verificação de status concluída"
    echo
}

# Função para mostrar métricas
show_metrics() {
    echo "6. Métricas disponíveis:"
    echo "  -> Aplicação: http://localhost:8080/actuator"
    echo "  -> Prometheus: http://localhost:9090"
    echo "  -> Grafana: http://localhost:3000 (admin/admin123)"
    echo "  -> Kafka UI: $KAFKA_UI_URL"
    echo "  -> MongoDB: http://localhost:8081 (admin/admin123)"
    echo
}

# Execução principal
main() {
    echo "Aguardando serviços estarem prontos..."
    sleep 10

    send_kafka_messages
    test_rate_limiter
    test_circuit_breaker
    test_high_volume
    check_system_status
    show_metrics

    echo "=== TODOS OS TESTES CONCLUÍDOS ==="
    echo "Verifique as métricas nas URLs fornecidas acima"
}

# Executa se chamado diretamente
if [[ "${BASH_SOURCE[0]}" == "${0}" ]]; then
    main "$@"
fi