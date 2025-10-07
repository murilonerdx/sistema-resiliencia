package com.example.resilience;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.EnableKafka;

/**
 * Aplicação Spring Boot para estudar padrões de resiliência com tecnologias reativas.
 * 
 * Recursos implementados:
 * - WebFlux com backpressure
 * - Kafka Reativo
 * - MongoDB Reativo
 * - Padrões de resiliência (Circuit Breaker, Rate Limiter, Bulkhead, Retry)
 */
@SpringBootApplication
@EnableKafka
public class SpringResilienceReactiveApplication {

    public static void main(String[] args) {
        SpringApplication.run(SpringResilienceReactiveApplication.class, args);
    }
}