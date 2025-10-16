package io.github.casasky.sqsbatch;

import software.amazon.awssdk.services.sqs.SqsAsyncClient;
import software.amazon.awssdk.services.sqs.model.SendMessageBatchRequestEntry;
import java.util.stream.Stream;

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