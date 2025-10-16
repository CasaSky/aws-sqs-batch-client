package io.github.casasky.sqsbatch;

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
    
    protected void validateQueueUrl(String queueUrl) {
        if (queueUrl == null || queueUrl.isBlank()) {
            throw new IllegalArgumentException("queueUrl cannot be null or blank");
        }
    }
    
    protected abstract SendMessageBatchRequestEntry createEntry(T message, int index);
    protected abstract Stream<T> getMessageStream();
    
    protected void executeInternal() {
        if (queueUrl == null) {
            throw new IllegalStateException("queueUrl must be set before calling execute()");
        }
        
        log.info("Starting batch streaming to queue: {}", queueUrl);
        long startTime = System.currentTimeMillis();
        AtomicLong processedCount = new AtomicLong(0);
        
        List<T> buffer = new ArrayList<>(batchSize);
        List<CompletableFuture<Object>> futures = new ArrayList<>();
        
        try {
            getMessageStream().forEach(message -> {
                buffer.add(message);
                processedCount.incrementAndGet();
                
                if (buffer.size() >= batchSize) {
                    futures.add(sendBatch(new ArrayList<>(buffer)));
                    buffer.clear();
                    
                    if (futures.size() >= maxConcurrency) {
                        waitForFutures(futures);
                        futures.clear();
                    }
                }
            });
            
            if (!buffer.isEmpty()) {
                futures.add(sendBatch(buffer));
            }
            
            if (!futures.isEmpty()) {
                waitForFutures(futures);
            }
            
            long duration = System.currentTimeMillis() - startTime;
            double throughput = duration > 0 ? (processedCount.get() * 1000.0) / duration : 0;
            
            log.info("Batch streaming completed. Processed: {}, Duration: {}ms, Throughput: {} msg/sec",
                    processedCount.get(), duration, throughput);
            
        } catch (Exception e) {
            throw new BatchProcessingException("Failed to process message stream", e);
        }
    }
    
    private CompletableFuture<Object> sendBatch(List<T> batch) {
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
    
    private void waitForFutures(List<CompletableFuture<Object>> futures) {
        try {
            CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();
        } catch (Exception e) {
            throw new BatchProcessingException("Error waiting for batch completion", e);
        }
    }
}