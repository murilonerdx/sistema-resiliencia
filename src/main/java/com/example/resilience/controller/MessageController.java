package com.example.resilience.controller;

import com.example.resilience.model.Message;
import com.example.resilience.service.MessageService;
import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import io.github.resilience4j.ratelimiter.annotation.RateLimiter;
import io.github.resilience4j.retry.annotation.Retry;
import jakarta.validation.Valid;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;


/**
 * Controller REST com padrões de resiliência para APIs HTTP.
 * Implementa:
 * - Rate Limiter: Controla 10 mil requisições conforme especificado
 * - Circuit Breaker: Proteção contra sobrecarga
 * - Retry: Tentativas automáticas
 * - Endpoints reativos com WebFlux
 */
@RestController
@RequestMapping("/api/messages")
public class MessageController {

    private static final Logger logger = LoggerFactory.getLogger(MessageController.class);

    private final MessageService messageService;
    private final KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    public MessageController(MessageService messageService, 
                           KafkaTemplate<String, String> kafkaTemplate) {
        this.messageService = messageService;
        this.kafkaTemplate = kafkaTemplate;
    }

    /**
     * Endpoint para criar mensagens com rate limiting
     * Configurado para lidar com 10 mil requisições HTTP
     */
    @PostMapping
    @RateLimiter(name = "httpApi", fallbackMethod = "createMessageFallback")
    @CircuitBreaker(name = "messageProcessor", fallbackMethod = "createMessageCircuitBreakerFallback")
    @Retry(name = "httpRetry")
    public Mono<ResponseEntity<Message>> createMessage(@Valid @RequestBody CreateMessageRequest request) {
        logger.info("Recebida requisição para criar mensagem: {}", request.getContent());

        return messageService.processMessage(request.getContent(), "HTTP_API")
                .map(message -> ResponseEntity.status(HttpStatus.CREATED).body(message))
                .doOnSuccess(response -> logger.info("Mensagem criada com sucesso"))
                .doOnError(error -> logger.error("Erro ao criar mensagem: {}", error.getMessage()))
                .onErrorReturn(ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).build());
    }

    /**
     * Fallback para rate limiter
     */
    public Mono<ResponseEntity<Message>> createMessageFallback(CreateMessageRequest request, Exception ex) {
        logger.warn("Rate limit excedido para criação de mensagem");

        Message errorMessage = new Message("Rate limit excedido");
        errorMessage.markAsFailed("Too many requests");

        return Mono.just(ResponseEntity.status(HttpStatus.TOO_MANY_REQUESTS).body(errorMessage));
    }

    /**
     * Fallback para circuit breaker
     */
    public Mono<ResponseEntity<Message>> createMessageCircuitBreakerFallback(CreateMessageRequest request, Exception ex) {
        logger.warn("Circuit breaker ativo para criação de mensagem");

        Message errorMessage = new Message("Serviço temporariamente indisponível");
        errorMessage.markAsFailed("Circuit breaker open");

        return Mono.just(ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).body(errorMessage));
    }

    /**
     * Endpoint para listar mensagens com paginação reativa
     */
    @GetMapping
    @RateLimiter(name = "httpApi")
    public Flux<Message> getMessages(
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "20") int size) {

        logger.info("Buscando mensagens - página: {}, tamanho: {}", page, size);

        return messageService.findMessages(page, size)
                .doOnNext(message -> logger.debug("Mensagem encontrada: {}", message.getId()))
                .doOnError(error -> logger.error("Erro ao buscar mensagens: {}", error.getMessage()));
    }

    /**
     * Endpoint para buscar mensagens por status
     */
    @GetMapping("/status/{status}")
    @RateLimiter(name = "httpApi")
    public Flux<Message> getMessagesByStatus(@PathVariable String status) {
        try {
            Message.ProcessingStatus processingStatus = Message.ProcessingStatus.valueOf(status.toUpperCase());
            logger.info("Buscando mensagens por status: {}", processingStatus);

            return messageService.findByStatus(processingStatus)
                    .doOnNext(message -> logger.debug("Mensagem com status {}: {}", status, message.getId()));
        } catch (IllegalArgumentException e) {
            logger.error("Status inválido: {}", status);
            return Flux.error(new IllegalArgumentException("Status inválido: " + status));
        }
    }

    /**
     * Endpoint para contar mensagens por status
     */
    @GetMapping("/count/{status}")
    @RateLimiter(name = "httpApi")
    public Mono<ResponseEntity<CountResponse>> countMessagesByStatus(@PathVariable String status) {
        try {
            Message.ProcessingStatus processingStatus = Message.ProcessingStatus.valueOf(status.toUpperCase());
            logger.info("Contando mensagens por status: {}", processingStatus);

            return messageService.countByStatus(processingStatus)
                    .map(count -> ResponseEntity.ok(new CountResponse(processingStatus.toString(), count)))
                    .doOnNext(response -> logger.info("Total de mensagens {}: {}", 
                        status, response.getBody().getCount()));
        } catch (IllegalArgumentException e) {
            return Mono.just(ResponseEntity.badRequest().build());
        }
    }

    /**
     * Endpoint para mensagens processadas hoje
     */
    @GetMapping("/today")
    @RateLimiter(name = "httpApi")
    public Flux<Message> getTodayMessages() {
        logger.info("Buscando mensagens processadas hoje");

        return messageService.findProcessedToday()
                .doOnNext(message -> logger.debug("Mensagem processada hoje: {}", message.getId()));
    }

    /**
     * Endpoint para enviar mensagem para Kafka (teste de integração)
     */
    @PostMapping("/kafka")
    @RateLimiter(name = "httpApi")
    public Mono<ResponseEntity<String>> sendToKafka(@RequestBody SendKafkaRequest request) {
        logger.info("Enviando mensagem para Kafka: {}", request.getMessage());

        return Mono.fromCallable(() -> {
            kafkaTemplate.send("resilience-messages", request.getMessage());
            return ResponseEntity.ok("Mensagem enviada para Kafka");
        })
        .doOnSuccess(response -> logger.info("Mensagem enviada para Kafka com sucesso"))
        .doOnError(error -> logger.error("Erro ao enviar para Kafka: {}", error.getMessage()))
        .onErrorReturn(ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                .body("Erro ao enviar mensagem"));
    }

    /**
     * Endpoint para reprocessar mensagens que falharam
     */
    @PostMapping("/retry-failed")
    @RateLimiter(name = "httpApi")
    public Flux<Message> retryFailedMessages(@RequestParam(defaultValue = "3") int maxRetries) {
        logger.info("Reprocessando mensagens falhadas com máximo de {} retries", maxRetries);

        return messageService.retryFailedMessages(maxRetries)
                .doOnNext(message -> logger.info("Mensagem reprocessada: {}", message.getId()));
    }

    /**
     * Endpoint de health check
     */
    @GetMapping("/health")
    public Mono<ResponseEntity<HealthResponse>> healthCheck() {
        return Mono.just(ResponseEntity.ok(new HealthResponse("OK", System.currentTimeMillis())));
    }

    /**
     * Endpoint para limpeza de mensagens antigas
     */
    @DeleteMapping("/cleanup")
    @RateLimiter(name = "httpApi")
    public Mono<ResponseEntity<String>> cleanupOldMessages(@RequestParam(defaultValue = "30") int daysToKeep) {
        logger.info("Iniciando limpeza de mensagens com mais de {} dias", daysToKeep);

        return messageService.cleanupOldMessages(daysToKeep)
                .map(deleted -> ResponseEntity.ok("Removidas " + deleted + " mensagens antigas"))
                .doOnNext(response -> logger.info("Limpeza concluída: {}", response.getBody()));
    }

    // DTOs
    public static class CreateMessageRequest {
        private String content;

        public String getContent() { return content; }
        public void setContent(String content) { this.content = content; }
    }

    public static class SendKafkaRequest {
        private String message;

        public String getMessage() { return message; }
        public void setMessage(String message) { this.message = message; }
    }

    public static class CountResponse {
        private String status;
        private Long count;

        public CountResponse(String status, Long count) {
            this.status = status;
            this.count = count;
        }

        public String getStatus() { return status; }
        public Long getCount() { return count; }
    }

    public static class HealthResponse {
        private String status;
        private Long timestamp;

        public HealthResponse(String status, Long timestamp) {
            this.status = status;
            this.timestamp = timestamp;
        }

        public String getStatus() { return status; }
        public Long getTimestamp() { return timestamp; }
    }
}