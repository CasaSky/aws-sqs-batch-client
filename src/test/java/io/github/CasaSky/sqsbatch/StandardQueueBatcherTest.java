package io.github.casasky.sqsbatch;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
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

    @Captor
    private ArgumentCaptor<SendMessageBatchRequest> requestCaptor;

    private static final String QUEUE_URL = "https://sqs.us-east-1.amazonaws.com/123/test-queue";

    @Test
    void shouldBatchMessagesCorrectly() {
        // Mock successful responses
        when(sqsClient.sendMessageBatch(any(SendMessageBatchRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(
                        SendMessageBatchResponse.builder()
                                .successful(SendMessageBatchResultEntry.builder().id("0").build())
                                .build()));

        // Send 25 messages with batch size 10
        Stream<String> messages = Stream.generate(() -> "test-message").limit(25);

        SqsBatcher.stream(messages, sqsClient)
                .toQueue(QUEUE_URL)
                .withBatchSize(10)
                .execute();

        // Verify 3 batches were sent (10 + 10 + 5)
        verify(sqsClient, times(3)).sendMessageBatch(requestCaptor.capture());

        List<SendMessageBatchRequest> requests = requestCaptor.getAllValues();
        assertEquals(10, requests.get(0).entries().size());
        assertEquals(10, requests.get(1).entries().size());
        assertEquals(5, requests.get(2).entries().size());
    }

    @Test
    void shouldRespectCustomBatchSize() {
        when(sqsClient.sendMessageBatch(any(SendMessageBatchRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(
                        SendMessageBatchResponse.builder().successful(List.of()).build()));

        Stream<String> messages = Stream.of("m1", "m2", "m3", "m4", "m5");

        SqsBatcher.stream(messages, sqsClient)
                .toQueue(QUEUE_URL)
                .withBatchSize(2)
                .execute();

        verify(sqsClient, times(3)).sendMessageBatch(requestCaptor.capture());

        List<SendMessageBatchRequest> requests = requestCaptor.getAllValues();
        assertEquals(2, requests.get(0).entries().size());
        assertEquals(2, requests.get(1).entries().size());
        assertEquals(1, requests.get(2).entries().size());
    }

    @Test
    void shouldThrowExceptionOnPartialFailure() {
        // Mock partial failure
        when(sqsClient.sendMessageBatch(any(SendMessageBatchRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(
                        SendMessageBatchResponse.builder()
                                .successful(List.of())
                                .failed(BatchResultErrorEntry.builder()
                                        .id("0")
                                        .code("InternalError")
                                        .message("Service unavailable")
                                        .build())
                                .build()));

        Stream<String> messages = Stream.of("msg1");

        assertThrows(BatchProcessingException.class, () ->
                SqsBatcher.stream(messages, sqsClient)
                        .toQueue(QUEUE_URL)
                        .execute());
    }

    @Test
    void shouldThrowExceptionOnSqsFailure() {
        // Mock complete failure
        when(sqsClient.sendMessageBatch(any(SendMessageBatchRequest.class)))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("Network error")));

        Stream<String> messages = Stream.of("msg1");

        assertThrows(BatchProcessingException.class, () ->
                SqsBatcher.stream(messages, sqsClient)
                        .toQueue(QUEUE_URL)
                        .execute());
    }

    @Test
    void shouldValidateNullInputs() {
        assertThrows(IllegalArgumentException.class, () ->
                SqsBatcher.stream(null, sqsClient));

        assertThrows(IllegalArgumentException.class, () ->
                SqsBatcher.stream(Stream.of("msg"), null));
    }

    @Test
    void shouldValidateQueueUrl() {
        assertThrows(IllegalArgumentException.class, () ->
                SqsBatcher.stream(Stream.of("msg"), sqsClient).toQueue(null));

        assertThrows(IllegalArgumentException.class, () ->
                SqsBatcher.stream(Stream.of("msg"), sqsClient).toQueue(""));
    }

    @Test
    void shouldValidateBatchSize() {
        assertThrows(IllegalArgumentException.class, () ->
                SqsBatcher.stream(Stream.of("msg"), sqsClient)
                        .toQueue(QUEUE_URL)
                        .withBatchSize(0));

        assertThrows(IllegalArgumentException.class, () ->
                SqsBatcher.stream(Stream.of("msg"), sqsClient)
                        .toQueue(QUEUE_URL)
                        .withBatchSize(11));
    }

    @Test
    void shouldRequireQueueUrlBeforeExecute() {
        assertThrows(IllegalStateException.class, () ->
                SqsBatcher.stream(Stream.of("msg"), sqsClient).execute());
    }
}