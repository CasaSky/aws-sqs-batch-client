// 1. Entity Class
@Entity
@Table(name = "events")
public class Event {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;
    private String payload;
    private LocalDateTime createdAt;
    // getters/setters
}

// 2. Configuration Class
@Configuration
@EnableAsync
public class AsyncConfig {
    
    @Bean(name = "sqsExecutor")
    public Executor sqsExecutor() {
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        executor.setCorePoolSize(30);
        executor.setMaxPoolSize(100);
        executor.setQueueCapacity(2000);
        executor.setThreadNamePrefix("sqs-async-");
        executor.setRejectedExecutionHandler(new ThreadPoolExecutor.CallerRunsPolicy());
        executor.initialize();
        return executor;
    }
    
    @Bean
    public SqsAsyncClient sqsAsyncClient() {
        return SqsAsyncClient.builder()
                .region(Region.US_EAST_1)
                .build();
    }
}

// 3. Optimized Service for Single-Event-Per-Group Scenario
@Service
@Slf4j
@Transactional(readOnly = true)
public class EventStreamService {
    
    @PersistenceContext
    private EntityManager entityManager;
    
    private final SqsAsyncClient sqsClient;
    private final String fifoQueueUrl = "your-queue-url.fifo";
    
    public EventStreamService(SqsAsyncClient sqsClient) {
        this.sqsClient = sqsClient;
    }
    
    public void streamEventsToFifo(LocalDateTime fromDate) {
        String query = "SELECT e FROM Event e WHERE e.createdAt >= :fromDate ORDER BY e.id";
        
        int fetchSize = 2000;
        
        try (Stream<Event> eventStream = entityManager
                .createQuery(query, Event.class)
                .setParameter("fromDate", fromDate)
                .setHint("jakarta.persistence.query.timeout", fetchSize)
                .setHint("org.hibernate.fetchSize", fetchSize)
                .setHint("org.hibernate.cacheable", false)
                .setHint("org.hibernate.readOnly", true)
                .getResultStream()) {
        
            List<Event> buffer = new ArrayList<>();
            List<CompletableFuture<Void>> futures = new ArrayList<>();
            AtomicLong processedCount = new AtomicLong(0);
            
            eventStream.forEach(event -> {
                buffer.add(event);
                processedCount.incrementAndGet();
                
                if (processedCount.get() % 5000 == 0) {
                    log.info("Processed {} events so far...", processedCount.get());
                }
                
                // Send batch every 10 events (regardless of groupId)
                if (buffer.size() >= 10) {
                    futures.add(sendMixedGroupBatch(new ArrayList<>(buffer)));
                    buffer.clear();
                }
                
                // Wait every 100 batches to prevent memory overflow
                if (futures.size() >= 100) {
                    CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();
                    futures.clear();
                    entityManager.clear();
                }
            });
        
            // Send remaining events
            if (!buffer.isEmpty()) {
                futures.add(sendMixedGroupBatch(buffer));
            }
            
            if (!futures.isEmpty()) {
                CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();
            }
            
            log.info("FIFO event streaming completed. Total events processed: {}", processedCount.get());
        }
    }
    
    private CompletableFuture<Void> sendMixedGroupBatch(List<Event> events) {
        List<SendMessageBatchRequestEntry> entries = new ArrayList<>();
        
        for (int i = 0; i < events.size(); i++) {
            Event event = events.get(i);
            String groupId = extractGroupId(event);
            
            entries.add(SendMessageBatchRequestEntry.builder()
                    .id(String.valueOf(i))
                    .messageBody(event.getPayload())
                    .messageGroupId(groupId)
                    .messageDeduplicationId(generateDeduplicationId(event))
                    .build());
        }
        
        SendMessageBatchRequest request = SendMessageBatchRequest.builder()
                .queueUrl(fifoQueueUrl)
                .entries(entries)
                .build();
        
        return sqsClient.sendMessageBatch(request)
                .thenApply(response -> {
                    log.debug("Mixed-group batch sent: {} messages, {} successful", 
                            entries.size(), response.successful().size());
                    if (!response.failed().isEmpty()) {
                        log.error("Batch failures: {}", response.failed().size());
                        response.failed().forEach(failed -> 
                            log.error("Failed message: id={}, code={}, message={}", 
                                    failed.id(), failed.code(), failed.message()));
                    }
                    return null;
                })
                .exceptionally(ex -> {
                    log.error("Failed to send mixed-group batch", ex);
                    return null;
                });
    }
    
    private String extractGroupId(Event event) {
        try {
            ObjectMapper mapper = new ObjectMapper();
            JsonNode node = mapper.readTree(event.getPayload());
            return node.has("groupId") ? node.get("groupId").asText() : "default-group";
        } catch (Exception e) {
            return "default-group";
        }
    }
    
    private String generateDeduplicationId(Event event) {
        return "event-" + event.getId();
    }
}

// 4. SQS Listener - Triggered by Queue Message
@Component
@Slf4j
public class EventStreamListener {
    
    private final EventStreamService streamService;
    
    public EventStreamListener(EventStreamService streamService) {
        this.streamService = streamService;
    }
    
    @SqsListener(value = "${sqs.trigger.queue.name}", deletionPolicy = SqsMessageDeletionPolicy.ON_SUCCESS)
    public void handleTriggerMessage(String message) {
        log.info("Received trigger message: {}", message);
        
        try {
            ObjectMapper mapper = new ObjectMapper();
            TriggerRequest request = mapper.readValue(message, TriggerRequest.class);
            
            LocalDateTime fromDate = request.getFromDate() != null 
                ? request.getFromDate() 
                : LocalDateTime.now().minusDays(1);
            
            log.info("Starting event streaming from date: {}", fromDate);
            
            streamService.streamEventsToFifo(fromDate);
            
            log.info("Event streaming completed successfully");
            
        } catch (Exception e) {
            log.error("Failed to process trigger message", e);
            throw new RuntimeException("Event streaming failed", e);
        }
    }
    
    @Data
    static class TriggerRequest {
        private LocalDateTime fromDate;
        private String filterCriteria;
    }
}

// 5. Configuration for SQS Listener
@Configuration
public class SqsListenerConfig {
    
    @Bean
    public SqsMessageListenerContainerFactory<Object> defaultSqsListenerContainerFactory(
            SqsAsyncClient sqsAsyncClient) {
        
        return SqsMessageListenerContainerFactory.builder()
                .sqsAsyncClient(sqsAsyncClient)
                .configure(options -> options
                        .maxConcurrentMessages(1)
                        .maxMessagesPerPoll(1)
                        .pollTimeout(Duration.ofSeconds(10))
                        .messageVisibilityTimeout(Duration.ofMinutes(15))
                )
                .build();
    }
}