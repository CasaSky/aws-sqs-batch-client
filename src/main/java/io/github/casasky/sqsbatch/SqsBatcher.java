package io.github.casasky.sqsbatch;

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