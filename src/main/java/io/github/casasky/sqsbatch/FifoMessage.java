package io.github.casasky.sqsbatch;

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