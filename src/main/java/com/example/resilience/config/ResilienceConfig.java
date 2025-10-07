package com.example.resilience.config;

import io.github.resilience4j.bulkhead.Bulkhead;
import io.github.resilience4j.bulkhead.BulkheadConfig;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.ratelimiter.RateLimiter;
import io.github.resilience4j.ratelimiter.RateLimiterConfig;
import io.github.resilience4j.retry.Retry;
import io.github.resilience4j.retry.RetryConfig;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;

/**
 * Configuração customizada do Resilience4j para padrões de resiliência.
 * Padrões implementados:
 * - Circuit Breaker: Evita chamadas para serviços falhando
 * - Rate Limiter: Controla taxa de requisições
 * - Bulkhead: Isola recursos para evitar cascata de falhas  
 * - Retry: Tentativas automáticas para falhas transientes
 */
@Configuration
public class ResilienceConfig {

    /**
     * Circuit Breaker para processamento de mensagens
     * Protege contra falhas em cascata no processamento
     */
    @Bean
    public CircuitBreaker messageProcessorCircuitBreaker() {
        CircuitBreakerConfig config = CircuitBreakerConfig.custom()
                .failureRateThreshold(50)                    // 50% taxa de falha para abrir
                .slowCallRateThreshold(50)                   // 50% taxa de chamadas lentas
                .slowCallDurationThreshold(Duration.ofSeconds(2)) // > 2s é considerado lento
                .permittedNumberOfCallsInHalfOpenState(3)    // 3 chamadas no estado meio-aberto
                .slidingWindowSize(100)                      // Janela deslizante de 100 chamadas
                .slidingWindowType(CircuitBreakerConfig.SlidingWindowType.COUNT_BASED)
                .minimumNumberOfCalls(10)                    // Mínimo 10 chamadas para calcular taxa
                .waitDurationInOpenState(Duration.ofSeconds(10)) // Aguarda 10s no estado aberto
                .automaticTransitionFromOpenToHalfOpenEnabled(true)
                .build();

        return CircuitBreaker.of("messageProcessor", config);
    }

    /**
     * Circuit Breaker para acesso ao banco de dados
     * Configuração mais conservadora para operações críticas
     */
    @Bean
    public CircuitBreaker databaseCircuitBreaker() {
        CircuitBreakerConfig config = CircuitBreakerConfig.custom()
                .failureRateThreshold(60)                    // 60% taxa de falha (mais tolerante)
                .slowCallRateThreshold(60)                   // 60% taxa de chamadas lentas
                .slowCallDurationThreshold(Duration.ofSeconds(5)) // > 5s é considerado lento para DB
                .permittedNumberOfCallsInHalfOpenState(2)    // Apenas 2 tentativas
                .slidingWindowSize(50)                       // Janela menor para DB
                .minimumNumberOfCalls(5)                     // Mínimo 5 chamadas
                .waitDurationInOpenState(Duration.ofSeconds(30)) // Aguarda mais tempo (30s)
                .build();

        return CircuitBreaker.of("databaseService", config);
    }

    /**
     * Rate Limiter para API HTTP
     * Controla 10 mil requisições conforme especificado
     */
    @Bean
    public RateLimiter httpRateLimiter() {
        RateLimiterConfig config = RateLimiterConfig.custom()
                .limitForPeriod(1000)                        // 1000 requests por período
                .limitRefreshPeriod(Duration.ofSeconds(1))   // Período de 1 segundo
                .timeoutDuration(Duration.ofSeconds(2))      // Timeout de 2s para obter permissão
                .build();

        return RateLimiter.of("httpApi", config);
    }

    /**
     * Rate Limiter para processamento Kafka
     * Configurado para alto volume (milhões de mensagens)
     */
    @Bean
    public RateLimiter kafkaRateLimiter() {
        RateLimiterConfig config = RateLimiterConfig.custom()
                .limitForPeriod(5000)                        // 5000 mensagens por segundo
                .limitRefreshPeriod(Duration.ofSeconds(1))   // Refresh a cada segundo
                .timeoutDuration(Duration.ofMillis(100))     // Timeout rápido (100ms)
                .build();

        return RateLimiter.of("kafkaProcessor", config);
    }

    /**
     * Bulkhead para processamento de mensagens
     * Isola recursos para evitar que uma falha afete todo o sistema
     */
    @Bean
    public Bulkhead messageProcessingBulkhead() {
        BulkheadConfig config = BulkheadConfig.custom()
                .maxConcurrentCalls(50)                      // Máximo 50 chamadas simultâneas
                .maxWaitDuration(Duration.ofMillis(100))     // Máximo 100ms de espera
                .build();

        return Bulkhead.of("messageProcessing", config);
    }

    /**
     * Bulkhead para acesso ao banco de dados
     * Pool menor e mais conservador para operações de DB
     */
    @Bean
    public Bulkhead databaseBulkhead() {
        BulkheadConfig config = BulkheadConfig.custom()
                .maxConcurrentCalls(25)                      // Máximo 25 acessos simultâneos
                .maxWaitDuration(Duration.ofMillis(200))     // Máximo 200ms de espera
                .build();

        return Bulkhead.of("databaseAccess", config);
    }

    /**
     * Retry para processamento de mensagens
     * Configurado para falhas transitórias comuns
     */
    @Bean
    public Retry messageRetry() {
        RetryConfig config = RetryConfig.custom()
                .maxAttempts(3)                              // Máximo 3 tentativas
                .waitDuration(Duration.ofSeconds(1))         // Espera 1s entre tentativas
                .retryOnException(throwable ->
                    // Retry apenas para exceções específicas
                    throwable instanceof org.springframework.dao.DataAccessException ||
                    throwable instanceof java.util.concurrent.TimeoutException ||
                    throwable instanceof org.springframework.kafka.KafkaException
                )
                .ignoreExceptions(IllegalArgumentException.class) // Não retry para argumentos inválidos
                .build();

        return Retry.of("messageRetry", config);
    }

    /**
     * Retry para requisições HTTP
     * Configuração mais rápida para APIs web
     */
    @Bean
    public Retry httpRetry() {
        RetryConfig config = RetryConfig.custom()
                .maxAttempts(2)                              // Apenas 2 tentativas para HTTP
                .waitDuration(Duration.ofMillis(500))        // Espera rápida (500ms)
                .retryOnException(throwable ->
                    // Retry para timeouts e erros de rede
                    throwable instanceof java.util.concurrent.TimeoutException ||
                    throwable instanceof java.net.ConnectException
                )
                .build();

        return Retry.of("httpRetry", config);
    }
}