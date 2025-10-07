package com.example.resilience.kafka;

import com.example.resilience.service.MessageService;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import reactor.kafka.receiver.KafkaReceiver;
import reactor.kafka.receiver.ReceiverRecord;
import reactor.util.retry.RetryBackoffSpec;

import java.time.Duration;

/**
 * Consumer Kafka reativo para processamento de alto volume.
 * Recursos implementados:
 * - Processamento reativo com backpressure
 * - Paralelização controlada
 * - Retry automático para falhas transitórias
 * - Commit manual para garantir processamento
 * - Métricas de performance
 */
@Service
public class ReactiveKafkaConsumerService {

    private static final Logger logger = LoggerFactory.getLogger(ReactiveKafkaConsumerService.class);

    private final KafkaReceiver<String, String> kafkaReceiver;
    private final MessageService messageService;

    @Value("${app.kafka.consumer.concurrency:10}")
    private int concurrency;

    @Value("${app.kafka.consumer.prefetch:1000}")
    private int prefetch;

    @Value("${app.processing.buffer-size:10000}")
    private int bufferSize;

    @Value("${app.processing.parallel-workers:20}")
    private int parallelWorkers;

    @Autowired
    public ReactiveKafkaConsumerService(KafkaReceiver<String, String> kafkaReceiver, 
                                      MessageService messageService) {
        this.kafkaReceiver = kafkaReceiver;
        this.messageService = messageService;
    }

    /**
     * Inicia o consumer reativo após a inicialização do bean
     */
    @PostConstruct
    public void startConsumer() {
        logger.info("Iniciando consumer Kafka reativo...");

        // Consumer principal para processamento de alto volume
        consumeMessages()
                .subscribe(
                    record -> logger.debug("Mensagem processada: offset={}", record.receiverOffset().offset()),
                    error -> logger.error("Erro no consumer: {}", error.getMessage()),
                    () -> logger.info("Consumer finalizado")
                );

        logger.info("Consumer Kafka reativo iniciado com {} workers paralelos", parallelWorkers);
    }

    /**
     * Consome mensagens do Kafka de forma reativa
     * Configurado para processar milhões de mensagens com backpressure automático
     */
    public Flux<ReceiverRecord<String, String>> consumeMessages() {
        return kafkaReceiver.receive()

                // Controle de backpressure - limita o número de mensagens em processamento
                .onBackpressureBuffer(bufferSize, 
                    record -> logger.warn("Buffer cheio - descartando mensagem: {}", record.value()))

                // Processamento paralelo controlado
                .flatMap(this::processRecord, parallelWorkers)

                // Agrupamento para commit em lote (otimização)
                .buffer(Duration.ofSeconds(1), Duration.ofDays(1000))  // Buffer por tempo OU por quantidade
                .flatMap(this::commitRecords)

                // Retry para falhas transitórias
                .retryWhen(RetryBackoffSpec.backoff(3, Duration.ofSeconds(1))
                    .maxBackoff(Duration.ofSeconds(10)))

                // Log de métricas
                .doOnNext(record -> {
                    if (record.receiverOffset().offset() % 10000 == 0) {
                        logger.info("Processadas {} mensagens", record.receiverOffset().offset());
                    }
                })

                // Tratamento de erros
                .doOnError(error -> logger.error("Erro crítico no consumer: {}", error.getMessage()))
                .onErrorResume(error -> {
                    logger.error("Reiniciando consumer após erro: {}", error.getMessage());
                    return Flux.empty(); // Permite reinicialização
                });
    }

    /**
     * Processa uma mensagem individual de forma assíncrona
     */
    private Mono<ReceiverRecord<String, String>> processRecord(ReceiverRecord<String, String> record) {
        return Mono.fromRunnable(() -> {
            logger.debug("Processando mensagem: partition={}, offset={}, value={}", 
                record.partition(), record.offset(), record.value());
        })
        .then(
            // Processa a mensagem através do serviço com padrões de resiliência
            messageService.processMessage(record.value(), "KAFKA")
                .subscribeOn(Schedulers.boundedElastic()) // Usa thread pool separado
                .doOnSuccess(message -> logger.debug("Mensagem salva: {}", message.getId()))
                .doOnError(error -> logger.error("Erro ao processar mensagem {}: {}", 
                    record.value(), error.getMessage()))
                .onErrorResume(error -> {
                    // Em caso de erro, registra mas não falha todo o fluxo
                    logger.warn("Falha no processamento - mensagem será commitada: {}", 
                        record.value());
                    return Mono.empty();
                })
        )
        .thenReturn(record); // Retorna o record para commit
    }

    /**
     * Commit em lote das mensagens processadas
     */
    private Flux<ReceiverRecord<String, String>> commitRecords(
            java.util.List<ReceiverRecord<String, String>> records) {

        if (records.isEmpty()) {
            return Flux.empty();
        }

        return Flux.fromIterable(records)
                .doOnComplete(() -> {
                    // Commit do último offset do lote
                    ReceiverRecord<String, String> lastRecord = records.get(records.size() - 1);
                    lastRecord.receiverOffset().acknowledge();

                    logger.debug("Committed batch of {} records, last offset: {}", 
                        records.size(), lastRecord.receiverOffset().offset());
                })
                .doOnError(error -> logger.error("Erro no commit do lote: {}", error.getMessage()));
    }

    /**
     * Processamento alternativo usando subscribe direto para testes de performance
     */
    public void startHighThroughputConsumer() {
        logger.info("Iniciando consumer de alta performance...");

        kafkaReceiver.receive()
                .parallel(parallelWorkers)          // Paralelização máxima
                .runOn(Schedulers.parallel())       // Usa scheduler paralelo
                .flatMap(record -> 
                    messageService.processMessage(record.value(), "KAFKA_PARALLEL")
                        .doFinally(signal -> record.receiverOffset().acknowledge())
                        .onErrorResume(error -> Mono.empty())
                )
                .sequential()                       // Volta para sequencial
                .subscribe(
                    message -> logger.debug("Processada: {}", message.getId()),
                    error -> logger.error("Erro: {}", error.getMessage())
                );
    }

    /**
     * Consumer com backpressure customizado para testes
     */
    public Flux<String> createBackpressureTestStream() {
        return kafkaReceiver.receive()
                .map(ReceiverRecord::value)
                .onBackpressureLatest()             // Mantém apenas a mensagem mais recente
                .sample(Duration.ofMillis(100))     // Amostragem de 100ms
                .doOnNext(msg -> logger.info("Backpressure sample: {}", msg));
    }

    /**
     * Métrica simples de mensagens por segundo
     */
    private long lastMetricTime = System.currentTimeMillis();
    private long processedCount = 0;

    private void logThroughputMetric() {
        processedCount++;
        long currentTime = System.currentTimeMillis();

        if (currentTime - lastMetricTime >= 10000) { // A cada 10 segundos
            double messagesPerSecond = processedCount / 10.0;
            logger.info("Throughput: {:.2f} mensagens/segundo", messagesPerSecond);

            lastMetricTime = currentTime;
            processedCount = 0;
        }
    }
}