package com.example.resilience.config;

import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.WriteConcern;
import com.mongodb.connection.ConnectionPoolSettings;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.mongodb.config.AbstractReactiveMongoConfiguration;
import org.springframework.data.mongodb.core.MongoAction;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.WriteConcernResolver;
import org.springframework.data.mongodb.repository.config.EnableReactiveMongoRepositories;

/**
 * Configuração do MongoDB para operações reativas de alto volume.
 * Otimizações para:
 * - Salvar milhões de mensagens
 * - Pool de conexões otimizado
 * - Write concerns adequados
 * - Timeouts configurados
 */
@Configuration
@EnableReactiveMongoRepositories(basePackages = "com.example.resilience.repository")
public class MongoConfig extends AbstractReactiveMongoConfiguration {

    @Value("${spring.data.mongodb.database}")
    private String databaseName;

    @Value("${spring.data.mongodb.uri}")
    private String mongoUri;

    @Override
    protected String getDatabaseName() {
        return databaseName;
    }

    /**
     * Configurações do cliente MongoDB otimizadas para alto volume
     */
    @Bean
    @Override
    public com.mongodb.reactivestreams.client.MongoClient reactiveMongoClient() {
        ConnectionPoolSettings poolSettings = ConnectionPoolSettings.builder()
                .maxSize(50)                    // Pool máximo de 50 conexões
                .minSize(10)                    // Pool mínimo de 10 conexões
                .maxWaitTime(30, java.util.concurrent.TimeUnit.SECONDS)  // 30s max wait
                .maxConnectionIdleTime(30, java.util.concurrent.TimeUnit.SECONDS) // 30s idle
                .maxConnectionLifeTime(60, java.util.concurrent.TimeUnit.SECONDS) // 60s max life
                .build();

        MongoClientSettings settings = MongoClientSettings.builder()
                .applyConnectionString(new ConnectionString(mongoUri))
                .applyToConnectionPoolSettings(builder -> 
                    builder.applySettings(poolSettings))

                // Configurações de socket e timeout
                .applyToSocketSettings(builder -> 
                    builder.connectTimeout(10, java.util.concurrent.TimeUnit.SECONDS)
                           .readTimeout(30, java.util.concurrent.TimeUnit.SECONDS))

                // Configurações de servidor
                .applyToServerSettings(builder -> 
                    builder.heartbeatFrequency(10, java.util.concurrent.TimeUnit.SECONDS)
                           .minHeartbeatFrequency(500, java.util.concurrent.TimeUnit.MILLISECONDS))

                // Write concern para performance
                .writeConcern(WriteConcern.W1) // Acknowledge do primary apenas
                .retryWrites(true)             // Retry automático
                .retryReads(true)              // Retry de leitura

                .build();

        return com.mongodb.reactivestreams.client.MongoClients.create(settings);
    }

    /**
     * Template reativo do MongoDB com configurações customizadas
     */
    @Bean
    public ReactiveMongoTemplate reactiveMongoTemplate() {
        ReactiveMongoTemplate template = new ReactiveMongoTemplate(reactiveMongoClient(), getDatabaseName());

        // Configurar write concern resolver para diferentes operações
        template.setWriteConcernResolver(new CustomWriteConcernResolver());

        return template;
    }

    /**
     * Write Concern Resolver customizado para otimizar diferentes tipos de operação
     */
    private static class CustomWriteConcernResolver implements WriteConcernResolver {

        @Override
        public WriteConcern resolve(MongoAction action) {
            // Para inserções em batch, usar write concern mais rápido
            if (action.getCollectionName().equals("messages")) {
                return WriteConcern.W1; // Apenas primary acknowledge
            }

            // Para outras operações, usar write concern padrão
            return WriteConcern.ACKNOWLEDGED;
        }
    }
}