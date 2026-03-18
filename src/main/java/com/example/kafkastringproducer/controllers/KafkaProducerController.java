package com.example.kafkastringproducer.controllers;

import com.example.kafkastringproducer.service.MessageProducer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.concurrent.CompletableFuture;

@RestController
@RequiredArgsConstructor
@Slf4j
@RequestMapping("/kafka-producer")
public class KafkaProducerController {
    private final MessageProducer messageProducer;

    @GetMapping("/send/{message}")
    public CompletableFuture<ResponseEntity<String>> sendMessage(@PathVariable String message){
        return messageProducer.sendMessage(message)
                .thenApply(result -> {
                    var metadata = result.getRecordMetadata();
                    return ResponseEntity.ok().body(
                            "Message published to Kafka. topic=%s, partition=%d, offset=%d"
                                    .formatted(result.getProducerRecord().topic(), metadata.partition(), metadata.offset())
                    );
                })
                .exceptionally(throwable -> ResponseEntity.internalServerError()
                        .body("Kafka publish failed: " + extractErrorMessage(throwable)));
    }

    @GetMapping("/send-burst")
    public CompletableFuture<ResponseEntity<Object>> sendBurstMessages(
            @RequestParam(defaultValue = "burst-message") String messagePrefix,
            @RequestParam(defaultValue = "100") int count
    ) {
        return messageProducer.sendBurstMessages(messagePrefix, count)
                .thenApply(summary -> ResponseEntity.ok().body((Object) summary))
                .exceptionally(throwable -> ResponseEntity.badRequest()
                        .body("Kafka burst publish failed: " + extractErrorMessage(throwable)));
    }

    private static String extractErrorMessage(Throwable throwable) {
        Throwable rootCause = throwable.getCause() != null ? throwable.getCause() : throwable;
        return rootCause.getMessage() != null ? rootCause.getMessage() : rootCause.toString();
    }
    
}
