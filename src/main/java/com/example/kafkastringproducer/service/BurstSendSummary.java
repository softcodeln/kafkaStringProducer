package com.example.kafkastringproducer.service;

public record BurstSendSummary(
        String topic,
        int requestedCount,
        int successCount,
        int failureCount,
        long durationMs
) {
}

