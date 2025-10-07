// Inicialização do MongoDB para otimização de alto volume
db = db.getSiblingDB('resilience_db');

// Criar usuário para a aplicação
db.createUser({
  user: 'app_user',
  pwd: 'app_password',
  roles: [
    {
      role: 'readWrite',
      db: 'resilience_db'
    }
  ]
});

// Criar collection com configurações otimizadas
db.createCollection('messages', {
  // Configurações para alto volume
  capped: false,
  validator: {
    $jsonSchema: {
      bsonType: 'object',
      required: ['content', 'timestamp', 'status'],
      properties: {
        content: { bsonType: 'string' },
        timestamp: { bsonType: 'date' },
        status: { 
          enum: ['PENDING', 'PROCESSING', 'PROCESSED', 'FAILED', 'RETRY'] 
        }
      }
    }
  }
});

// Criar índices otimizados para consultas frequentes
db.messages.createIndex({ 'status': 1 });                    // Busca por status
db.messages.createIndex({ 'timestamp': 1 });                 // Busca por data
db.messages.createIndex({ 'processedAt': 1 });              // Mensagens processadas
db.messages.createIndex({ 'source': 1 });                   // Busca por source
db.messages.createIndex({ 'retryCount': 1 });               // Para retry logic
db.messages.createIndex({ 'status': 1, 'retryCount': 1 });  // Índice composto para retry

// Índice TTL para limpeza automática (opcional)
db.messages.createIndex({ 'timestamp': 1 }, { expireAfterSeconds: 2592000 }); // 30 dias

print('MongoDB inicializado com otimizações para alto volume');