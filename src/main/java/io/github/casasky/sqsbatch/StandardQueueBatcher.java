package io.github.casasky.sqsbatch;

import software.amazon.awssdk.services.sqs.SqsAsyncClient;
import software.amazon.awssdk.services.sqs.model.SendMessageBatchRequestEntry;
import java.util.stream.Stream;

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