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
class FifoQueueBatcherTest {

    @Mock
    private SqsAsyncClient sqsClient;

    @Captor
    private ArgumentCaptor<SendMessageBatchRequest> requestCaptor;

    private static final String FIFO_QUEUE_URL = "https://sqs.us-east-1.amazonaws.com/123/test.fifo";

    @Test
    void shouldIncludeGroupIdAndDeduplicationId() {
        when(sqsClient.sendMessageBatch(any(SendMessageBatchRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(
                        SendMessageBatchResponse.builder().successful(List.of()).build()));

        Stream<FifoMessage> messages = Stream.of(
                new FifoMessage("group1", "dedup1", "payload1"),
                new FifoMessage("group2", "dedup2", "payload2")
        );

        SqsBatcher.streamFifo(messages, sqsClient)
                .toQueue(FIFO_QUEUE_URL)
                .execute();

        verify(sqsClient).sendMessageBatch(requestCaptor.capture());

        SendMessageBatchRequest request = requestCaptor.getValue();
        assertEquals(2, request.entries().size());

        SendMessageBatchRequestEntry entry1 = request.entries().get(0);
        assertEquals("group1", entry1.messageGroupId());
        assertEquals("dedup1", entry1.messageDeduplicationId());
        assertEquals("payload1", entry1.messageBody());
    }

    @Test
    void shouldBatchFifoMessagesCorrectly() {
        when(sqsClient.sendMessageBatch(any(SendMessageBatchRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(
                        SendMessageBatchResponse.builder().successful(List.of()).build()));

        Stream<FifoMessage> messages = Stream.generate(() ->
                new FifoMessage("group1", "dedup", "payload")
        ).limit(15);

        SqsBatcher.streamFifo(messages, sqsClient)
                .toQueue(FIFO_QUEUE_URL)
                .withBatchSize(10)
                .execute();

        verify(sqsClient, times(2)).sendMessageBatch(requestCaptor.capture());

        List<SendMessageBatchRequest> requests = requestCaptor.getAllValues();
        assertEquals(10, requests.get(0).entries().size());
        assertEquals(5, requests.get(1).entries().size());
    }

    @Test
    void shouldRejectNonFifoQueueUrl() {
        Stream<FifoMessage> messages = Stream.of(
                new FifoMessage("group1", "dedup1", "payload1")
        );

        assertThrows(IllegalArgumentException.class, () ->
                SqsBatcher.streamFifo(messages, sqsClient)
                        .toQueue("https://sqs.us-east-1.amazonaws.com/123/standard-queue"));
    }

    @Test
    void shouldValidateFifoMessageFields() {
        assertThrows(IllegalArgumentException.class, () ->
                new FifoMessage(null, "dedup", "payload"));

        assertThrows(IllegalArgumentException.class, () ->
                new FifoMessage("group", null, "payload"));

        assertThrows(IllegalArgumentException.class, () ->
                new FifoMessage("group", "dedup", null));

        assertThrows(IllegalArgumentException.class, () ->
                new FifoMessage("", "dedup", "payload"));

        assertThrows(IllegalArgumentException.class, () ->
                new FifoMessage("group", "", "payload"));
    }

    @Test
    void shouldThrowExceptionOnFailure() {
        when(sqsClient.sendMessageBatch(any(SendMessageBatchRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(
                        SendMessageBatchResponse.builder()
                                .failed(BatchResultErrorEntry.builder()
                                        .id("0")
                                        .code("Error")
                                        .build())
                                .build()));

        Stream<FifoMessage> messages = Stream.of(
                new FifoMessage("group1", "dedup1", "payload1")
        );

        assertThrows(BatchProcessingException.class, () ->
                SqsBatcher.streamFifo(messages, sqsClient)
                        .toQueue(FIFO_QUEUE_URL)
                        .execute());
    }
}