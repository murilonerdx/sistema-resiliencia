package com.example.resilience.repository;

import com.example.resilience.model.Message;
import org.springframework.data.mongodb.repository.ReactiveMongoRepository;
import org.springframework.data.mongodb.repository.Query;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.LocalDateTime;

/**
 * Repository reativo para operações com mensagens no MongoDB.
 * Utiliza Spring Data MongoDB Reactive para operações não-bloqueantes.
 */
@Repository
public interface MessageRepository extends ReactiveMongoRepository<Message, String> {

    /**
     * Busca mensagens por status
     */
    Flux<Message> findByStatus(Message.ProcessingStatus status);

    /**
     * Busca mensagens por período de tempo
     */
    Flux<Message> findByTimestampBetween(LocalDateTime start, LocalDateTime end);

    /**
     * Busca mensagens que falharam e podem ser reprocessadas
     */
    @Query("{ 'status': 'FAILED', 'retryCount': { $lt: ?0 } }")
    Flux<Message> findFailedMessagesForRetry(int maxRetries);

    /**
     * Conta mensagens por status
     */
    Mono<Long> countByStatus(Message.ProcessingStatus status);

    /**
     * Busca mensagens por source
     */
    Flux<Message> findBySource(String source);

    /**
     * Busca mensagens processadas hoje
     */
    @Query("{ 'processedAt': { $gte: ?0, $lt: ?1 } }")
    Flux<Message> findProcessedToday(LocalDateTime startOfDay, LocalDateTime endOfDay);

    /**
     * Remove mensagens antigas (cleanup)
     */
    @Query(value = "{ 'timestamp': { $lt: ?0 } }", delete = true)
    Mono<Long> deleteOldMessages(LocalDateTime cutoffDate);
}