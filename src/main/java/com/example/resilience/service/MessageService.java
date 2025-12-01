package com.example.resilience.service;

import com.example.resilience.model.Message;
import com.example.resilience.repository.MessageRepository;
import io.github.resilience4j.bulkhead.annotation.Bulkhead;
import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import io.github.resilience4j.ratelimiter.annotation.RateLimiter;
import io.github.resilience4j.retry.annotation.Retry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import reactor.util.retry.RetryBackoffSpec;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;

/**
 * Serviço para processamento de mensagens com padrões de resiliência.
 * Implementa:
 * - Circuit Breaker: Proteção contra falhas em cascata
 * - Rate Limiter: Controle de taxa de processamento
 * - Bulkhead: Isolamento de recursos
 * - Retry: Tentativas automáticas para falhas transitórias
 * - Backpressure: Controle de fluxo reativo
 */
@Service
public class MessageService {

    private static final Logger logger = LoggerFactory.getLogger(MessageService.class);

    private final MessageRepository messageRepository;
    private final ReactiveMongoTemplate mongoTemplate;

    @Value("${app.processing.buffer-size:10000}")
    private int bufferSize;

    @Value("${app.processing.parallel-workers:20}")
    private int parallelWorkers;

    @Value("${app.mongodb.batch.size:1000}")
    private int batchSize;

    @Autowired
    public MessageService(MessageRepository messageRepository, ReactiveMongoTemplate mongoTemplate) {
        this.messageRepository = messageRepository;
        this.mongoTemplate = mongoTemplate;
    }

    /**
     * Processa uma única mensagem com todos os padrões de resiliência aplicados
     */
    @CircuitBreaker(name = "messageProcessor", fallbackMethod = "processMessageFallback")
    @RateLimiter(name = "kafkaProcessor")
    @Bulkhead(name = "messageProcessing")
    @Retry(name = "messageRetry")
    public Mono<Message> processMessage(String content, String source) {
        logger.debug("Processando mensagem: {}", content);

        return Mono.fromCallable(() -> {
            // Simula processamento da mensagem
            Message message = new Message(content, source);
            message.setStatus(Message.ProcessingStatus.PROCESSING);

            // Simula algum processamento (validação, transformação, etc.)
            if (content.contains("ERROR")) {
                throw new RuntimeException("Erro simulado no processamento");
            }

            return message;
        })
        .subscribeOn(Schedulers.boundedElastic())
        .flatMap(this::saveMessage)
        .doOnSuccess(msg -> logger.info("Mensagem processada com sucesso: {}", msg.getId()))
        .doOnError(error -> {
            logger.error("Erro ao processar mensagem: {}", error.getMessage());
            // Handle error appropriately
        });
    }

    /**
     * Fallback para quando o Circuit Breaker está aberto
     */
    public Mono<Message> processMessageFallback(String content, String source, Exception ex) {
        logger.warn("Circuit Breaker ativo - usando fallback para mensagem: {}", content);

        Message failedMessage = new Message(content, source);
        failedMessage.markAsFailed("Circuit Breaker ativo: " + ex.getMessage());

        return Mono.just(failedMessage);
    }

    /**
     * Processamento em lote com backpressure para alto volume
     * Configurado para lidar com milhões de mensagens
     */
    public Flux<Message> processMessagesInBatches(Flux<String> contentStream) {
        return contentStream
                .buffer(batchSize)                          // Agrupa em lotes
                .delayElements(Duration.ofMillis(10))       // Controla backpressure
                .flatMap(this::processBatch, parallelWorkers) // Processa em paralelo
                .onBackpressureBuffer(bufferSize)           // Buffer para backpressure
                .doOnNext(message -> logger.debug("Mensagem processada em lote: {}", message.getId()))
                .doOnError(error -> logger.error("Erro no processamento em lote: {}", error.getMessage()));
    }

    /**
     * Processa um lote de mensagens de forma otimizada
     */
    private Flux<Message> processBatch(List<String> contentBatch) {
        return Flux.fromIterable(contentBatch)
                .map(content -> new Message(content, "BATCH_PROCESSING"))
                .collectList()
                .flatMap(this::saveBatch)
                .flatMapMany(Flux::fromIterable)
                .retryWhen(RetryBackoffSpec.backoff(3, Duration.ofMillis(100)))
                .onErrorResume(error -> {
                    logger.error("Erro ao processar lote: {}", error.getMessage());
                    return Flux.empty();
                });
    }

    /**
     * Salva uma mensagem individual com Circuit Breaker
     */
    @CircuitBreaker(name = "databaseService", fallbackMethod = "saveMessageFallback")
    @Bulkhead(name = "databaseAccess")
    @Retry(name = "messageRetry")
    public Mono<Message> saveMessage(Message message) {
        message.markAsProcessed();
        return messageRepository.save(message)
                .doOnSuccess(saved -> logger.debug("Mensagem salva no banco: {}", saved.getId()))
                .doOnError(error -> logger.error("Erro ao salvar mensagem: {}", error.getMessage()));
    }

    /**
     * Fallback para operações de banco de dados
     */
    public Mono<Message> saveMessageFallback(Message message, Exception ex) {
        logger.warn("Fallback ativado para salvamento - Circuit Breaker do DB aberto: {}", ex.getMessage());
        message.markAsFailed("Database Circuit Breaker ativo");
        return Mono.just(message);
    }

    /**
     * Salva lote de mensagens de forma otimizada
     */
    public Mono<List<Message>> saveBatch(List<Message> messages) {
        messages.forEach(Message::markAsProcessed);

        return mongoTemplate.insertAll(messages)
                .collectList()
                .doOnSuccess(saved -> logger.info("Lote de {} mensagens salvo", messages.size()))
                .doOnError(error -> logger.error("Erro ao salvar lote: {}", error.getMessage()));
    }

    /**
     * Busca mensagens com paginação reativa
     */
    public Flux<Message> findMessages(int page, int size) {
        return messageRepository.findAll()
                .skip((long) page * size)
                .take(size)
                .doOnNext(message -> logger.debug("Mensagem encontrada: {}", message.getId()));
    }

    /**
     * Busca mensagens por status
     */
    public Flux<Message> findByStatus(Message.ProcessingStatus status) {
        return messageRepository.findByStatus(status)
                .doOnNext(message -> logger.debug("Mensagem com status {}: {}", status, message.getId()));
    }

    /**
     * Conta total de mensagens por status
     */
    public Mono<Long> countByStatus(Message.ProcessingStatus status) {
        return messageRepository.countByStatus(status)
                .doOnNext(count -> logger.info("Total de mensagens com status {}: {}", status, count));
    }

    /**
     * Busca mensagens processadas hoje
     */
    public Flux<Message> findProcessedToday() {
        LocalDateTime startOfDay = LocalDateTime.now().toLocalDate().atStartOfDay();
        LocalDateTime endOfDay = startOfDay.plusDays(1);

        return messageRepository.findProcessedToday(startOfDay, endOfDay)
                .doOnNext(message -> logger.debug("Mensagem processada hoje: {}", message.getId()));
    }

    /**
     * Limpa mensagens antigas (manutenção)
     */
    public Mono<Long> cleanupOldMessages(int daysToKeep) {
        LocalDateTime cutoffDate = LocalDateTime.now().minusDays(daysToKeep);

        return messageRepository.deleteOldMessages(cutoffDate)
                .doOnSuccess(deleted -> logger.info("Removidas {} mensagens antigas", deleted));
    }

    /**
     * Reprocessa mensagens que falharam
     */
    public Flux<Message> retryFailedMessages(int maxRetries) {
        return messageRepository.findFailedMessagesForRetry(maxRetries)
                .flatMap(message -> {
                    message.incrementRetryCount();
                    message.setStatus(Message.ProcessingStatus.RETRY);

                    return processMessage(message.getContent(), message.getSource())
                            .onErrorResume(error -> {
                                message.markAsFailed("Retry falhou: " + error.getMessage());
                                return messageRepository.save(message);
                            });
                })
                .doOnNext(message -> logger.info("Mensagem reprocessada: {}", message.getId()));
    }
}