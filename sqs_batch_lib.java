// ============================================
// 1. Core API - Functional Style
// ============================================

/**
 * Fluent API for batch processing streams to AWS SQS with high performance
 */
public class SqsBatchStreamer<T> {
    
    private final Stream<T> source;
    private final SqsAsyncClient sqsClient;
    private String queueUrl;
    private int batchSize = 10; // SQS max batch size
    private int maxConcurrency = 100;
    private Function<T, String> messageBodyExtractor;
    private Function<T, String> groupIdExtractor; // For FIFO
    private Function<T, String> deduplicationIdExtractor; // For FIFO
    private BiConsumer<T, Throwable> errorHandler;
    private Consumer<BatchMetrics> metricsConsumer;
    
    private SqsBatchStreamer(Stream<T> source, SqsAsyncClient sqsClient) {
        this.source = source;
        this.sqsClient = sqsClient;
    }
    
    /**
     * Entry point for batch streaming
     */
    public static <T> SqsBatchStreamer<T> stream(Stream<T> source, SqsAsyncClient sqsClient) {
        return new SqsBatchStreamer<>(source, sqsClient);
    }
    
    /**
     * Set the target SQS queue URL
     */
    public SqsBatchStreamer<T> toQueue(String queueUrl) {
        this.queueUrl = queueUrl;
        return this;
    }
    
    /**
     * Set batch size (default: 10, SQS max)
     */
    public SqsBatchStreamer<T> withBatchSize(int batchSize) {
        if (batchSize < 1 || batchSize > 10) {
            throw new IllegalArgumentException("Batch size must be between 1 and 10");
        }
        this.batchSize = batchSize;
        return this;
    }
    
    /**
     * Set max concurrent batch requests (default: 100)
     */
    public SqsBatchStreamer<T> withMaxConcurrency(int maxConcurrency) {
        this.maxConcurrency = maxConcurrency;
        return this;
    }
    
    /**
     * Extract message body from entity
     */
    public SqsBatchStreamer<T> mapToMessageBody(Function<T, String> extractor) {
        this.messageBodyExtractor = extractor;
        return this;
    }
    
    /**
     * For FIFO queues: extract message group ID
     */
    public SqsBatchStreamer<T> withGroupId(Function<T, String> extractor) {
        this.groupIdExtractor = extractor;
        return this;
    }
    
    /**
     * For FIFO queues: extract deduplication ID
     */
    public SqsBatchStreamer<T> withDeduplicationId(Function<T, String> extractor) {
        this.deduplicationIdExtractor = extractor;
        return this;
    }
    
    /**
     * Handle errors for individual items
     */
    public SqsBatchStreamer<T> onError(BiConsumer<T, Throwable> errorHandler) {
        this.errorHandler = errorHandler;
        return this;
    }
    
    /**
     * Receive metrics after completion
     */
    public SqsBatchStreamer<T> withMetrics(Consumer<BatchMetrics> metricsConsumer) {
        this.metricsConsumer = metricsConsumer;
        return this;
    }
    
    /**
     * Execute the batch streaming operation
     */
    public BatchResult execute() {
        validateConfiguration();
        
        long startTime = System.currentTimeMillis();
        AtomicLong processedCount = new AtomicLong(0);
        AtomicLong successCount = new AtomicLong(0);
        AtomicLong failureCount = new AtomicLong(0);
        
        List<T> buffer = new ArrayList<>(batchSize);
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        
        try {
            source.forEach(item -> {
                buffer.add(item);
                processedCount.incrementAndGet();
                
                if (buffer.size() >= batchSize) {
                    List<T> batchToSend = new ArrayList<>(buffer);
                    futures.add(sendBatch(batchToSend, successCount, failureCount));
                    buffer.clear();
                    
                    // Backpressure: wait when too many in-flight requests
                    if (futures.size() >= maxConcurrency) {
                        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();
                        futures.clear();
                    }
                }
            });
            
            // Send remaining items
            if (!buffer.isEmpty()) {
                futures.add(sendBatch(buffer, successCount, failureCount));
            }
            
            // Wait for all remaining futures
            if (!futures.isEmpty()) {
                CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();
            }
            
            long duration = System.currentTimeMillis() - startTime;
            
            BatchMetrics metrics = new BatchMetrics(
                processedCount.get(),
                successCount.get(),
                failureCount.get(),
                duration
            );
            
            if (metricsConsumer != null) {
                metricsConsumer.accept(metrics);
            }
            
            return new BatchResult(metrics);
            
        } catch (Exception e) {
            throw new BatchProcessingException("Failed to process stream", e);
        }
    }
    
    private CompletableFuture<Void> sendBatch(List<T> batch, AtomicLong successCount, AtomicLong failureCount) {
        List<SendMessageBatchRequestEntry> entries = new ArrayList<>();
        
        for (int i = 0; i < batch.size(); i++) {
            T item = batch.get(i);
            String messageBody = messageBodyExtractor.apply(item);
            
            SendMessageBatchRequestEntry.Builder entryBuilder = SendMessageBatchRequestEntry.builder()
                    .id(String.valueOf(i))
                    .messageBody(messageBody);
            
            // Add FIFO-specific attributes if extractors are provided
            if (groupIdExtractor != null) {
                entryBuilder.messageGroupId(groupIdExtractor.apply(item));
            }
            if (deduplicationIdExtractor != null) {
                entryBuilder.messageDeduplicationId(deduplicationIdExtractor.apply(item));
            }
            
            entries.add(entryBuilder.build());
        }
        
        SendMessageBatchRequest request = SendMessageBatchRequest.builder()
                .queueUrl(queueUrl)
                .entries(entries)
                .build();
        
        return sqsClient.sendMessageBatch(request)
                .thenApply(response -> {
                    successCount.addAndGet(response.successful().size());
                    
                    if (!response.failed().isEmpty()) {
                        failureCount.addAndGet(response.failed().size());
                        
                        if (errorHandler != null) {
                            response.failed().forEach(failed -> {
                                int index = Integer.parseInt(failed.id());
                                T item = batch.get(index);
                                errorHandler.accept(item, new SqsBatchException(failed));
                            });
                        }
                    }
                    return null;
                })
                .exceptionally(ex -> {
                    failureCount.addAndGet(batch.size());
                    
                    if (errorHandler != null) {
                        batch.forEach(item -> errorHandler.accept(item, ex));
                    }
                    return null;
                });
    }
    
    private void validateConfiguration() {
        if (queueUrl == null || queueUrl.isEmpty()) {
            throw new IllegalStateException("Queue URL must be specified");
        }
        if (messageBodyExtractor == null) {
            throw new IllegalStateException("Message body extractor must be specified");
        }
    }
}

// ============================================
// 2. Supporting Classes
// ============================================

@Data
@AllArgsConstructor
public class BatchMetrics {
    private final long totalProcessed;
    private final long successCount;
    private final long failureCount;
    private final long durationMs;
    
    public double getThroughput() {
        return durationMs > 0 ? (totalProcessed * 1000.0) / durationMs : 0;
    }
    
    public double getSuccessRate() {
        return totalProcessed > 0 ? (successCount * 100.0) / totalProcessed : 0;
    }
}

@Data
@AllArgsConstructor
public class BatchResult {
    private final BatchMetrics metrics;
    
    public boolean isSuccess() {
        return metrics.getFailureCount() == 0;
    }
}

public class BatchProcessingException extends RuntimeException {
    public BatchProcessingException(String message, Throwable cause) {
        super(message, cause);
    }
}

public class SqsBatchException extends RuntimeException {
    private final BatchResultErrorEntry errorEntry;
    
    public SqsBatchException(BatchResultErrorEntry errorEntry) {
        super(String.format("SQS batch error: code=%s, message=%s", 
            errorEntry.code(), errorEntry.message()));
        this.errorEntry = errorEntry;
    }
    
    public BatchResultErrorEntry getErrorEntry() {
        return errorEntry;
    }
}

// ============================================
// 3. Usage Examples
// ============================================

// Example 1: Simple Standard Queue
public class StandardQueueExample {
    public void streamToStandardQueue(Stream<Event> events, SqsAsyncClient sqsClient) {
        BatchResult result = SqsBatchStreamer.stream(events, sqsClient)
                .toQueue("https://sqs.us-east-1.amazonaws.com/123456/my-queue")
                .mapToMessageBody(Event::getPayload)
                .withBatchSize(10)
                .withMaxConcurrency(100)
                .onError((event, error) -> 
                    log.error("Failed to send event {}: {}", event.getId(), error.getMessage()))
                .withMetrics(metrics -> 
                    log.info("Processed {} events in {}ms, throughput: {}/sec", 
                        metrics.getTotalProcessed(), 
                        metrics.getDurationMs(), 
                        metrics.getThroughput()))
                .execute();
        
        if (result.isSuccess()) {
            log.info("All events sent successfully!");
        }
    }
}

// Example 2: FIFO Queue with Group ID
public class FifoQueueExample {
    public void streamToFifoQueue(Stream<Event> events, SqsAsyncClient sqsClient) {
        SqsBatchStreamer.stream(events, sqsClient)
                .toQueue("https://sqs.us-east-1.amazonaws.com/123456/my-queue.fifo")
                .mapToMessageBody(Event::getPayload)
                .withGroupId(event -> extractGroupId(event))
                .withDeduplicationId(event -> "event-" + event.getId())
                .withBatchSize(10)
                .withMaxConcurrency(100)
                .execute();
    }
    
    private String extractGroupId(Event event) {
        try {
            ObjectMapper mapper = new ObjectMapper();
            JsonNode node = mapper.readTree(event.getPayload());
            return node.has("groupId") ? node.get("groupId").asText() : "default";
        } catch (Exception e) {
            return "default";
        }
    }
}

// Example 3: From Database Stream
public class DatabaseStreamExample {
    
    @PersistenceContext
    private EntityManager entityManager;
    
    @Transactional(readOnly = true)
    public void streamFromDatabase(SqsAsyncClient sqsClient) {
        try (Stream<Event> eventStream = entityManager
                .createQuery("SELECT e FROM Event e ORDER BY e.id", Event.class)
                .setHint("org.hibernate.fetchSize", 2000)
                .setHint("org.hibernate.cacheable", false)
                .setHint("org.hibernate.readOnly", true)
                .getResultStream()) {
            
            SqsBatchStreamer.stream(eventStream, sqsClient)
                    .toQueue("https://sqs.us-east-1.amazonaws.com/123456/events.fifo")
                    .mapToMessageBody(Event::getPayload)
                    .withGroupId(this::extractGroupId)
                    .withDeduplicationId(e -> "event-" + e.getId())
                    .execute();
        }
    }
    
    private String extractGroupId(Event event) {
        // Your extraction logic
        return "group-" + (event.getId() % 3);
    }
}