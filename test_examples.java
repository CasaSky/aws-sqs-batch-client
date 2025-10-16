// ============================================
// StandardQueueBatcherTest.java
// ============================================
package io.github.sqsbatch;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import software.amazon.awssdk.services.sqs.SqsAsyncClient;
import software.amazon.awssdk.services.sqs.model.*;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class StandardQueueBatcherTest {

    @Mock
    private SqsAsyncClient sqsClient;

    private static final String QUEUE_URL = "https://sqs.us-east-1.amazonaws.com/123/test-queue";

    @BeforeEach
    void setUp() {
        // Mock successful response
        SendMessageBatchResponse successResponse = SendMessageBatchResponse.builder()
                .successful(SendMessageBatchResultEntry.builder().id("0").build())
                .failed(List.of())
                .build();

        when(sqsClient.sendMessageBatch(any(SendMessageBatchRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(successResponse));
    }

    @Test
    void testStreamWithSingleBatch() {
        Stream<String> messages = Stream.of("msg1", "msg2", "msg3");

        SqsBatcher.stream(messages, sqsClient)
                .toQueue(QUEUE_URL)
                .execute();

        verify(sqsClient, times(1)).sendMessageBatch(any(SendMessageBatchRequest.class));
    }

    @Test
    void testStreamWithMultipleBatches() {
        Stream<String> messages = Stream.generate(() -> "message")
                .limit(25); // 3 batches (10 + 10 + 5)

        SqsBatcher.stream(messages, sqsClient)
                .toQueue(QUEUE_URL)
                .withBatchSize(10)
                .execute();

        verify(sqsClient, times(3)).sendMessageBatch(any(SendMessageBatchRequest.class));
    }

    @Test
    void testCustomBatchSize() {
        Stream<String> messages = Stream.of("msg1", "msg2", "msg3", "msg4", "msg5", "msg6");

        SqsBatcher.stream(messages, sqsClient)
                .toQueue(QUEUE_URL)
                .withBatchSize(5)
                .execute();

        verify(sqsClient, times(2)).sendMessageBatch(any(SendMessageBatchRequest.class));
    }

    @Test
    void testNullMessagesThrowsException() {
        assertThrows(IllegalArgumentException.class, () ->
                SqsBatcher.stream(null, sqsClient));
    }

    @Test
    void testNullSqsClientThrowsException() {
        assertThrows(IllegalArgumentException.class, () ->
                SqsBatcher.stream(Stream.of("msg"), null));
    }

    @Test
    void testNullQueueUrlThrowsException() {
        assertThrows(IllegalArgumentException.class, () ->
                SqsBatcher.stream(Stream.of("msg"), sqsClient)
                        .toQueue(null));
    }

    @Test
    void testExecuteWithoutQueueUrlThrowsException() {
        Stream<String> messages = Stream.of("msg1");

        assertThrows(IllegalStateException.class, () ->
                SqsBatcher.stream(messages, sqsClient).execute());
    }

    @Test
    void testInvalidBatchSizeThrowsException() {
        assertThrows(IllegalArgumentException.class, () ->
                SqsBatcher.stream(Stream.of("msg"), sqsClient)
                        .toQueue(QUEUE_URL)
                        .withBatchSize(11)); // Max is 10

        assertThrows(IllegalArgumentException.class, () ->
                SqsBatcher.stream(Stream.of("msg"), sqsClient)
                        .toQueue(QUEUE_URL)
                        .withBatchSize(0)); // Min is 1
    }

    @Test
    void testInvalidMaxConcurrencyThrowsException() {
        assertThrows(IllegalArgumentException.class, () ->
                SqsBatcher.stream(Stream.of("msg"), sqsClient)
                        .toQueue(QUEUE_URL)
                        .withMaxConcurrency(0));
    }

    @Test
    void testFailedBatchThrowsException() {
        // Mock failed response
        SendMessageBatchResponse failedResponse = SendMessageBatchResponse.builder()
                .successful(List.of())
                .failed(BatchResultErrorEntry.builder()
                        .id("0")
                        .code("Error")
                        .message("Failed")
                        .build())
                .build();

        when(sqsClient.sendMessageBatch(any(SendMessageBatchRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(failedResponse));

        Stream<String> messages = Stream.of("msg1");

        assertThrows(BatchProcessingException.class, () ->
                SqsBatcher.stream(messages, sqsClient)
                        .toQueue(QUEUE_URL)
                