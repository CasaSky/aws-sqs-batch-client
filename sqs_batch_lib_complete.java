// ============================================
// PROJECT STRUCTURE
// ============================================
/*
aws-sqs-batch-client/
├── pom.xml
├── LICENSE
├── README.md
├── src/
│   ├── main/
│   │   └── java/
│   │       └── io/
│   │           └── github/
│   │               └── sqsbatch/
│   │                   ├── SqsBatcher.java
│   │                   ├── AbstractQueueBatcher.java (NEW - shared logic)
│   │                   ├── StandardQueueBatcher.java
│   │                   ├── FifoQueueBatcher.java
│   │                   ├── FifoMessage.java
│   │                   └── BatchProcessingException.java
│   └── test/
│       └── java/
│           └── io/
│               └── github/
│                   └── sqsbatch/
│                       ├── StandardQueueBatcherTest.java
│                       └── FifoQueueBatcherTest.java
*/

// ============================================
// 1. FifoMessage.java (unchanged)
// ============================================
package io.github.sqsbatch;

/**
 * Represents a message for FIFO queues with required attributes.
 */
public record FifoMessage(String groupId, String deduplicationId, String payload) {
    
    public FifoMessage {
        if (groupId == null || groupId.isBlank()) {
            throw new IllegalArgumentException("groupId cannot be null or blank");
        }
        if (deduplicationId == null || deduplicationId.isBlank()) {
            throw new IllegalArgumentException("deduplicationId cannot be null or blank");
        }
        if (payload == null) {
            throw new IllegalArgumentException("payload cannot be null");
        }
    }
}

// ============================================
// 2. BatchProcessingException.java (unchanged)
// ============================================
package io.github.sqsbatch;

public class BatchProcessingException extends RuntimeException {
    
    public BatchProcessingException(String message) {
        super(message);
    }
    
    public BatchProcessingException(String message, Throwable cause) {
        super(message, cause);
    }
}

// ============================================
// 3. SqsBatcher.java (unchanged)
// ============================================
package io.github.sqsbatch;

import software.amazon.awssdk.services.sqs.SqsAsyncClient;
import java.util.stream.Stream;

public final class SqsBatcher {
    
    private SqsBatcher() {}
    
    public static StandardQueueBatcher stream(Stream<String> messages, SqsAsyncClient sqsClient) {
        return new StandardQueueBatcher(messages, sqsClient);
    }
    
    public static FifoQueueBatcher streamFifo(Stream<FifoMessage> messages, SqsAsyncClient sqsClient) {
        return new FifoQueueBatcher(messages, sqsClient);
    }
}

// ============================================
// 4. AbstractQueueBatcher.java (NEW - shared logic)
// ============================================
package io.github.sqsbatch;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.services.sqs.SqsAsyncClient;
import software.amazon.awssdk.services.sqs.model.SendMessageBatchRequest;
import software.amazon.awssdk.services.sqs.model.SendMessageBatchRequestEntry;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;

/**
 * Abstract base class containing shared batching logic.
 */
abstract class AbstractQueueBatcher<T> {
    
    private static final Logger log = LoggerFactory.getLogger(AbstractQueueBatcher.class);
    protected static final int DEFAULT_BATCH_SIZE = 10;
    protected static final int DEFAULT_MAX_CONCURRENCY = 100;
    
    protected final SqsAsyncClient sqsClient;
    protected String queueUrl;
    protected int batchSize = DEFAULT_BATCH_SIZE;
    protected int maxConcurrency = DEFAULT_MAX_CONCURRENCY;
    
    protected AbstractQueueBatcher(SqsAsyncClient sqsClient) {
        if (sqsClient == null) {
            throw new IllegalArgumentException("sqsClient cannot be null");
        }
        this.sqsClient = sqsClient;
    }
    
    /**
     * Validate queue URL. Can be overridden for specific validation (e.g., FIFO).
     */
    protected void validateQueueUrl(String queueUrl) {
        if (queueUrl == null || queueUrl.isBlank()) {
            throw new IllegalArgumentException("queueUrl cannot be null or blank");
        }
    }
    
    /**
     * Convert message to SendMessageBatchRequestEntry.
     * Subclasses implement this to handle Standard vs FIFO specific attributes.
     */
    protected abstract SendMessageBatchRequestEntry createEntry(T message, int index);
    
    /**
     * Get the stream of messages to process.
     */
    protected abstract Stream<T> getMessageStream();
    
    /**
     * Execute the batch streaming operation.
     */
    protected void executeInternal() {
        if (queueUrl == null) {
            throw new IllegalStateException("queueUrl must be set before calling execute()");
        }
        
        log.info("Starting batch streaming to queue: {}", queueUrl);
        long startTime = System.currentTimeMillis();
        AtomicLong processedCount = new AtomicLong(0);
        
        List<T> buffer = new ArrayList<>(batchSize);
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        
        try {
            getMessageStream().forEach(message -> {
                buffer.add(message);
                processedCount.incrementAndGet();
                
                if (buffer.size() >= batchSize) {
                    futures.add(sendBatch(new ArrayList<>(buffer)));
                    buffer.clear();
                    
                    // Backpressure control
                    if (futures.size() >= maxConcurrency) {
                        waitForFutures(futures);
                        futures.clear();
                    }
                }
            });
            
            // Send remaining messages
            if (!buffer.isEmpty()) {
                futures.add(sendBatch(buffer));
            }
            
            // Wait for all remaining futures
            if (!futures.isEmpty()) {
                waitForFutures(futures);
            }
            
            long duration = System.currentTimeMillis() - startTime;
            double throughput = duration > 0 ? (processedCount.get() * 1000.0) / duration : 0;
            
            log.info("Batch streaming completed. Processed: {}, Duration: {}ms, Throughput: {:.2f} msg/sec",
                    processedCount.get(), duration, throughput);
            
        } catch (Exception e) {
            throw new BatchProcessingException("Failed to process message stream", e);
        }
    }
    
    private CompletableFuture<Void> sendBatch(List<T> batch) {
        List<SendMessageBatchRequestEntry> entries = new ArrayList<>(batch.size());
        
        for (int i = 0; i < batch.size(); i++) {
            entries.add(createEntry(batch.get(i), i));
        }
        
        SendMessageBatchRequest request = SendMessageBatchRequest.builder()
                .queueUrl(queueUrl)
                .entries(entries)
                .build();
        
        return sqsClient.sendMessageBatch(request)
                .thenApply(response -> {
                    if (!response.failed().isEmpty()) {
                        String errorMsg = String.format("Batch send failed. %d of %d messages failed",
                                response.failed().size(), entries.size());
                        log.error(errorMsg);
                        response.failed().forEach(failed ->
                                log.error("Failed message id={}, code={}, message={}",
                                        failed.id(), failed.code(), failed.message()));
                        throw new BatchProcessingException(errorMsg);
                    }
                    log.debug("Batch sent successfully: {} messages", response.successful().size());
                    return null;
                })
                .exceptionally(ex -> {
                    log.error("Failed to send batch", ex);
                    throw new BatchProcessingException("Failed to send batch to SQS", ex);
                });
    }
    
    private void waitForFutures(List<CompletableFuture<Void>> futures) {
        try {
            CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();
        } catch (Exception e) {
            throw new BatchProcessingException("Error waiting for batch completion", e);
        }
    }
}

// ============================================
// 5. StandardQueueBatcher.java (simplified)
// ============================================
package io.github.sqsbatch;

import software.amazon.awssdk.services.sqs.SqsAsyncClient;
import software.amazon.awssdk.services.sqs.model.SendMessageBatchRequestEntry;
import java.util.stream.Stream;

/**
 * Batcher for standard (non-FIFO) SQS queues.
 */
public final class StandardQueueBatcher extends AbstractQueueBatcher<String> {
    
    private final Stream<String> messages;
    
    StandardQueueBatcher(Stream<String> messages, SqsAsyncClient sqsClient) {
        super(sqsClient);
        if (messages == null) {
            throw new IllegalArgumentException("messages stream cannot be null");
        }
        this.messages = messages;
    }
    
    public StandardQueueBatcher toQueue(String queueUrl) {
        validateQueueUrl(queueUrl);
        this.queueUrl = queueUrl;
        return this;
    }
    
    public StandardQueueBatcher withBatchSize(int batchSize) {
        if (batchSize < 1 || batchSize > 10) {
            throw new IllegalArgumentException("batchSize must be between 1 and 10");
        }
        this.batchSize = batchSize;
        return this;
    }
    
    public StandardQueueBatcher withMaxConcurrency(int maxConcurrency) {
        if (maxConcurrency < 1) {
            throw new IllegalArgumentException("maxConcurrency must be at least 1");
        }
        this.maxConcurrency = maxConcurrency;
        return this;
    }
    
    public void execute() {
        executeInternal();
    }
    
    @Override
    protected Stream<String> getMessageStream() {
        return messages;
    }
    
    @Override
    protected SendMessageBatchRequestEntry createEntry(String message, int index) {
        return SendMessageBatchRequestEntry.builder()
                .id(String.valueOf(index))
                .messageBody(message)
                .build();
    }
}

// ============================================
// 6. FifoQueueBatcher.java (simplified)
// ============================================
package io.github.sqsbatch;

import software.amazon.awssdk.services.sqs.SqsAsyncClient;
import software.amazon.awssdk.services.sqs.model.SendMessageBatchRequestEntry;
import java.util.stream.Stream;

/**
 * Batcher for FIFO SQS queues.
 */
public final class FifoQueueBatcher extends AbstractQueueBatcher<FifoMessage> {
    
    private final Stream<FifoMessage> messages;
    
    FifoQueueBatcher(Stream<FifoMessage> messages, SqsAsyncClient sqsClient) {
        super(sqsClient);
        if (messages == null) {
            throw new IllegalArgumentException("messages stream cannot be null");
        }
        this.messages = messages;
    }
    
    public FifoQueueBatcher toQueue(String queueUrl) {
        validateQueueUrl(queueUrl);
        if (!queueUrl.endsWith(".fifo")) {
            throw new IllegalArgumentException("FIFO queue URL must end with .fifo");
        }
        this.queueUrl = queueUrl;
        return this;
    }
    
    public FifoQueueBatcher withBatchSize(int batchSize) {
        if (batchSize < 1 || batchSize > 10) {
            throw new IllegalArgumentException("batchSize must be between 1 and 10");
        }
        this.batchSize = batchSize;
        return this;
    }
    
    public FifoQueueBatcher withMaxConcurrency(int maxConcurrency) {
        if (maxConcurrency < 1) {
            throw new IllegalArgumentException("maxConcurrency must be at least 1");
        }
        this.maxConcurrency = maxConcurrency;
        return this;
    }
    
    public void execute() {
        executeInternal();
    }
    
    @Override
    protected Stream<FifoMessage> getMessageStream() {
        return messages;
    }
    
    @Override
    protected SendMessageBatchRequestEntry createEntry(FifoMessage message, int index) {
        return SendMessageBatchRequestEntry.builder()
                .id(String.valueOf(index))
                .messageBody(message.payload())
                .messageGroupId(message.groupId())
                .messageDeduplicationId(message.deduplicationId())
                .build();
    }
}