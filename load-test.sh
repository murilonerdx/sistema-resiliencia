#!/bin/bash

# Script para gerar carga de trabalho intensa
# Simula os 9 milhões de mensagens e 10 mil requisições HTTP

echo "=== TESTE DE CARGA ALTA ==="
echo "Simulando 9 milhões de mensagens Kafka e 10 mil requisições HTTP"
echo

KAFKA_TOPIC="resilience-messages"
APP_URL="http://localhost:8080/api/messages"

# Função para enviar mensagens Kafka em paralelo
kafka_load_test() {
    echo "Iniciando teste de carga Kafka (simulação de 9 milhões)..."

    # Usar múltiplos processos para simular carga alta
    for batch in {1..90}; do
        {
            for i in {1..10000}; do
                echo "Load test message batch-$batch-msg-$i" | \
                docker exec -i kafka kafka-console-producer \
                    --broker-list localhost:29092 \
                    --topic $KAFKA_TOPIC \
                    > /dev/null 2>&1
            done
            echo "Batch $batch concluído (100k mensagens)"
        } &

        # Limita para não sobrecarregar o sistema de teste
        if [ $((batch % 10)) -eq 0 ]; then
            wait # Aguarda batches anteriores
            echo "-> $((batch * 100000)) mensagens enviadas"
            sleep 5 # Pausa para backpressure
        fi
    done

    wait
    echo "✓ Teste de carga Kafka concluído"
}

# Função para requisições HTTP em paralelo
http_load_test() {
    echo "Iniciando teste de carga HTTP (10 mil requisições)..."

    for batch in {1..100}; do
        {
            for i in {1..100}; do
                curl -s -X POST $APP_URL \
                    -H "Content-Type: application/json" \
                    -d "{\"content\": \"HTTP Load Test batch-$batch-req-$i\"}" \
                    > /dev/null 2>&1
            done
        } &

        if [ $((batch % 10)) -eq 0 ]; then
            echo "-> $((batch * 100)) requisições HTTP enviadas"
        fi
    done

    wait
    echo "✓ Teste de carga HTTP concluído"
}

# Função para monitorar durante o teste
monitor_system() {
    echo "Monitorando sistema durante teste de carga..."

    while true; do
        processed=$(curl -s $APP_URL/count/PROCESSED | jq -r '.count' 2>/dev/null || echo "N/A")
        failed=$(curl -s $APP_URL/count/FAILED | jq -r '.count' 2>/dev/null || echo "N/A")

        echo "$(date): Processadas: $processed, Falhadas: $failed"
        sleep 30
    done
}

# Função principal
main() {
    echo "Iniciando teste de carga alta..."
    echo "ATENÇÃO: Este teste pode consumir muitos recursos!"

    # Inicia monitoramento em background
    monitor_system &
    MONITOR_PID=$!

    # Executa testes de carga em paralelo
    {
        kafka_load_test
    } &
    KAFKA_PID=$!

    {
        sleep 10 # Aguarda Kafka começar
        http_load_test
    } &
    HTTP_PID=$!

    # Aguarda conclusão
    wait $KAFKA_PID
    wait $HTTP_PID

    # Para monitoramento
    kill $MONITOR_PID 2>/dev/null

    echo "=== TESTE DE CARGA CONCLUÍDO ==="
    echo "Verifique as métricas nos dashboards"
}

# Pergunta confirmação antes de executar
read -p "Deseja executar o teste de carga alta? (y/N): " -n 1 -r
echo
if [[ $REPLY =~ ^[Yy]$ ]]; then
    main
else
    echo "Teste cancelado."
fi