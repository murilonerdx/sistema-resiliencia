package com.example.resilience.model;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Document;
import org.springframework.data.mongodb.core.mapping.Field;

import java.time.LocalDateTime;
import java.util.Objects;

/**
 * Modelo de dados para mensagens processadas pelo sistema.
 * Representa uma mensagem recebida do Kafka e armazenada no MongoDB.
 */
@Document(collection = "messages")
public class Message {

    @Id
    private String id;

    @NotBlank(message = "Content cannot be blank")
    @Field("content")
    private String content;

    @NotNull(message = "Timestamp cannot be null")
    @Field("timestamp")
    private LocalDateTime timestamp;

    @Field("processed_at")
    private LocalDateTime processedAt;

    @Field("source")
    private String source;

    @Field("status")
    private ProcessingStatus status;

    @Field("retry_count")
    private Integer retryCount;

    @Field("error_message")
    private String errorMessage;

    public Message() {
        this.timestamp = LocalDateTime.now();
        this.status = ProcessingStatus.PENDING;
        this.retryCount = 0;
    }

    public Message(String content) {
        this();
        this.content = content;
    }

    public Message(String content, String source) {
        this(content);
        this.source = source;
    }

    // Getters and Setters
    public String getId() {
        return id;
    }

    public void setId(String id) {
        this.id = id;
    }

    public String getContent() {
        return content;
    }

    public void setContent(String content) {
        this.content = content;
    }

    public LocalDateTime getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(LocalDateTime timestamp) {
        this.timestamp = timestamp;
    }

    public LocalDateTime getProcessedAt() {
        return processedAt;
    }

    public void setProcessedAt(LocalDateTime processedAt) {
        this.processedAt = processedAt;
    }

    public String getSource() {
        return source;
    }

    public void setSource(String source) {
        this.source = source;
    }

    public ProcessingStatus getStatus() {
        return status;
    }

    public void setStatus(ProcessingStatus status) {
        this.status = status;
    }

    public Integer getRetryCount() {
        return retryCount;
    }

    public void setRetryCount(Integer retryCount) {
        this.retryCount = retryCount;
    }

    public String getErrorMessage() {
        return errorMessage;
    }

    public void setErrorMessage(String errorMessage) {
        this.errorMessage = errorMessage;
    }

    public void incrementRetryCount() {
        this.retryCount = (this.retryCount == null) ? 1 : this.retryCount + 1;
    }

    public void markAsProcessed() {
        this.status = ProcessingStatus.PROCESSED;
        this.processedAt = LocalDateTime.now();
    }

    public void markAsFailed(String errorMessage) {
        this.status = ProcessingStatus.FAILED;
        this.errorMessage = errorMessage;
        this.processedAt = LocalDateTime.now();
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        Message message = (Message) o;
        return Objects.equals(id, message.id);
    }

    @Override
    public int hashCode() {
        return Objects.hash(id);
    }

    @Override
    public String toString() {
        return "Message{" +
                "id='" + id + '\'' +
                ", content='" + content + '\'' +
                ", timestamp=" + timestamp +
                ", processedAt=" + processedAt +
                ", source='" + source + '\'' +
                ", status=" + status +
                ", retryCount=" + retryCount +
                ", errorMessage='" + errorMessage + '\'' +
                '}';
    }

    /**
     * Status do processamento da mensagem
     */
    public enum ProcessingStatus {
        PENDING,    // Aguardando processamento
        PROCESSING, // Em processamento
        PROCESSED,  // Processada com sucesso
        FAILED,     // Falhou no processamento
        RETRY       // Em retry
    }
}