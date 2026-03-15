package com.frauddetection.benchmark;

import java.util.Collections;
import java.util.List;

public record BenchmarkResult(
    String protocolName,
    List<Long> rebalanceLatenciesMs,
    List<Long> processingGapsMs,
    long totalRecordsProcessed
) {
    public double avgRebalanceLatencyMs() {
        if (rebalanceLatenciesMs.isEmpty()) return 0.0;
        return rebalanceLatenciesMs.stream()
                .mapToLong(Long::longValue)
                .average()
                .orElse(0.0);
    }

    public double p99RebalanceLatencyMs() {
        if (rebalanceLatenciesMs.isEmpty()) return 0.0;
        var sorted = rebalanceLatenciesMs.stream().sorted().toList();
        int idx = (int) Math.ceil(sorted.size() * 0.99) - 1;
        return sorted.get(Math.max(0, idx));
    }

    public double maxRebalanceLatencyMs() {
        return rebalanceLatenciesMs.stream()
                .mapToLong(Long::longValue)
                .max()
                .orElse(0);
    }

    public double maxProcessingGapMs() {
        return processingGapsMs.stream()
                .mapToLong(Long::longValue)
                .max()
                .orElse(0);
    }

    public double avgProcessingGapMs() {
        if (processingGapsMs.isEmpty()) return 0.0;
        return processingGapsMs.stream()
                .mapToLong(Long::longValue)
                .average()
                .orElse(0.0);
    }
}
