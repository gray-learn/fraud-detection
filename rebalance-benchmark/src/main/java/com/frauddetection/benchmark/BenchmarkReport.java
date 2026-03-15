package com.frauddetection.benchmark;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.util.LinkedHashMap;
import java.util.Map;

public class BenchmarkReport {
    private static final Logger LOG = LoggerFactory.getLogger(BenchmarkReport.class);

    public static void generate(BenchmarkResult... results) {
        // Print formatted comparison table
        System.out.println();
        System.out.println("╔══════════════════════════════════════════════════════════════════════════════════════╗");
        System.out.println("║                    KIP-848 Rebalance Protocol Benchmark Results                     ║");
        System.out.println("╠═══════════════════╦════════════════╦════════════════╦════════════════╦══════════════╣");
        System.out.println("║ Protocol          ║ Avg Rebal (ms) ║ P99 Rebal (ms) ║ Max Gap (ms)   ║ Records      ║");
        System.out.println("╠═══════════════════╬════════════════╬════════════════╬════════════════╬══════════════╣");

        for (BenchmarkResult result : results) {
            System.out.printf("║ %-17s ║ %14.1f ║ %14.1f ║ %14.1f ║ %12d ║%n",
                    result.protocolName(),
                    result.avgRebalanceLatencyMs(),
                    result.p99RebalanceLatencyMs(),
                    result.maxProcessingGapMs(),
                    result.totalRecordsProcessed());
        }

        System.out.println("╚═══════════════════╩════════════════╩════════════════╩════════════════╩══════════════╝");
        System.out.println();

        // Analysis
        if (results.length >= 3) {
            double eagerAvg = results[0].avgRebalanceLatencyMs();
            double kip848Avg = results[2].avgRebalanceLatencyMs();

            if (eagerAvg > 0 && kip848Avg > 0) {
                double speedup = eagerAvg / kip848Avg;
                System.out.printf("KIP-848 is %.1fx faster than eager rebalance (avg latency)%n", speedup);
            }

            double eagerGap = results[0].maxProcessingGapMs();
            double kip848Gap = results[2].maxProcessingGapMs();
            if (eagerGap > 0 && kip848Gap > 0) {
                System.out.printf("Processing gap reduction: %.1fms (eager) -> %.1fms (KIP-848)%n",
                        eagerGap, kip848Gap);
            }
        }

        // Write JSON report
        try {
            ObjectMapper mapper = new ObjectMapper();
            mapper.enable(SerializationFeature.INDENT_OUTPUT);

            var report = new LinkedHashMap<String, Object>();
            report.put("title", "KIP-848 Rebalance Protocol Benchmark");
            report.put("timestamp", java.time.Instant.now().toString());

            for (BenchmarkResult result : results) {
                var entry = new LinkedHashMap<String, Object>();
                entry.put("avgRebalanceLatencyMs", result.avgRebalanceLatencyMs());
                entry.put("p99RebalanceLatencyMs", result.p99RebalanceLatencyMs());
                entry.put("maxRebalanceLatencyMs", result.maxRebalanceLatencyMs());
                entry.put("maxProcessingGapMs", result.maxProcessingGapMs());
                entry.put("avgProcessingGapMs", result.avgProcessingGapMs());
                entry.put("totalRecordsProcessed", result.totalRecordsProcessed());
                entry.put("rebalanceCount", result.rebalanceLatenciesMs().size());
                report.put(result.protocolName(), entry);
            }

            File outputFile = new File("benchmark-results.json");
            mapper.writeValue(outputFile, report);
            LOG.info("Benchmark results written to: {}", outputFile.getAbsolutePath());
        } catch (Exception e) {
            LOG.error("Failed to write benchmark results JSON", e);
        }
    }
}
