package com.example.kafkastringproducer.service;

import com.example.kafkastringproducer.config.KafkaProperties;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;

@Service
@Slf4j
public class MessageProducer {
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final String topic;
    private final int maxBurstSize;

    public MessageProducer(
            KafkaTemplate<String, Object> kafkaTemplate,
            KafkaProperties kafkaProperties
    ) {
        this.kafkaTemplate = kafkaTemplate;
        this.topic = kafkaProperties.topic();
        this.maxBurstSize = kafkaProperties.maxBurstSize();
    }

    public CompletableFuture<SendResult<String, Object>> sendMessage(String message){
        String key = null;

        try {
            CompletableFuture<SendResult<String, Object>> future = kafkaTemplate.send(topic, message);

            future.whenComplete((result, throwable) -> {
                if (throwable != null) {
                    log.error(
                            "Kafka publish failed. topic={}, key={}, partition={}, offset={}, error={}",
                            topic,
                            key,
                            "unavailable",
                            "unavailable",
                            throwable.getMessage(),
                            throwable
                    );
                    return;
                }

                var metadata = result.getRecordMetadata();
                var record = result.getProducerRecord();
                log.info(
                        "Kafka publish succeeded. topic={}, key={}, value={}, partition={}, offset={}",
                        record.topic(),
                        record.key(),
                        record.value(),
                        metadata.partition(),
                        metadata.offset()
                );
            });

            return future;
        } catch (Exception ex) {
            log.error(
                    "Kafka publish request failed before broker acknowledgement. topic={}, key={}, partition={}, offset={}, error={}",
                    topic,
                    key,
                    "unavailable",
                    "unavailable",
                    ex.getMessage(),
                    ex
            );
            return CompletableFuture.failedFuture(ex);
        }
    }

    public CompletableFuture<BurstSendSummary> sendBurstMessages(String messagePrefix, int count) {
        if (count <= 0) {
            return CompletableFuture.failedFuture(new IllegalArgumentException("count must be greater than 0"));
        }
        if (count > maxBurstSize) {
            return CompletableFuture.failedFuture(
                    new IllegalArgumentException("count exceeds configured max-burst-size=" + maxBurstSize)
            );
        }

        long startNanos = System.nanoTime();
        List<CompletableFuture<SendResult<String, Object>>> sendFutures = new ArrayList<>(count);
        for (int index = 0; index < count; index++) {
            String payload = messagePrefix + "-" + index;
            sendFutures.add(sendMessage(payload));
        }

        CompletableFuture<Void> all = CompletableFuture.allOf(sendFutures.toArray(new CompletableFuture[0]));
        return all.handle((ignored, throwable) -> {
            int successCount = 0;
            int failureCount = 0;
            for (CompletableFuture<SendResult<String, Object>> future : sendFutures) {
                if (future.isCompletedExceptionally()) {
                    failureCount++;
                } else {
                    successCount++;
                }
            }

            long durationMs = (System.nanoTime() - startNanos) / 1_000_000;
            log.info(
                    "Kafka burst completed. topic={}, requestedCount={}, successCount={}, failureCount={}, durationMs={}",
                    topic,
                    count,
                    successCount,
                    failureCount,
                    durationMs
            );

            return new BurstSendSummary(topic, count, successCount, failureCount, durationMs);
        });
    }
}
