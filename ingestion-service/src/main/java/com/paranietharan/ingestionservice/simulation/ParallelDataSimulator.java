package com.paranietharan.ingestionservice.simulation;

import com.paranietharan.ingestionservice.dto.EnergyUsageDto;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.MediaType;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

import java.time.Instant;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;

@Slf4j
@Component
@ConditionalOnProperty(name = "simulation.mode", havingValue = "parallel", matchIfMissing = true)
public class ParallelDataSimulator implements CommandLineRunner {

    private final RestClient restClient = RestClient.create();
    private final int parallelThreads;
    private final int requestsPerInterval;
    private final String ingestionEndpoint;
    private final ExecutorService executorService;

    public ParallelDataSimulator(
            @Value("${simulation.parallel-threads}") int parallelThreads,
            @Value("${simulation.requests-per-interval}") int requestsPerInterval,
            @Value("${simulation.endpoint}") String ingestionEndpoint) {
        this.parallelThreads = Math.max(1, parallelThreads);
        this.requestsPerInterval = requestsPerInterval;
        this.ingestionEndpoint = ingestionEndpoint;
        this.executorService = Executors.newFixedThreadPool(this.parallelThreads);
    }

    @Override
    public void run(String... args) {
        log.info("ParallelDataSimulator started with {} threads...", parallelThreads);
    }

    @Scheduled(initialDelay = 5000, fixedRateString = "${simulation.interval-ms}")
    public void sendMockData() {
        int batchSize = requestsPerInterval / parallelThreads;
        int remainder = requestsPerInterval % parallelThreads;

        for (int i = 0; i < parallelThreads; i++) {
            int requestsForThread = batchSize + (i < remainder ? 1 : 0);
            executorService.submit(() -> {
                ThreadLocalRandom random = ThreadLocalRandom.current();
                for (int j = 0; j < requestsForThread; j++) {
                    EnergyUsageDto dto = EnergyUsageDto.builder()
                            .deviceId(random.nextLong(1, 200))
                            .energyConsumed(Math.round(random.nextDouble(0.0, 2.0) * 100.0) / 100.0)
                            .timestamp(Instant.now())
                            .build();
                    try {
                        restClient.post()
                                .uri(ingestionEndpoint)
                                .contentType(MediaType.APPLICATION_JSON)
                                .body(dto)
                                .retrieve()
                                .toBodilessEntity();
                        log.info("Sent mock data: {}", dto);
                    } catch (Exception e) {
                        log.error("Failed to send data: {}", e.getMessage());
                    }
                }
            });
        }
    }

    @PreDestroy
    public void shutdown() {
        executorService.shutdownNow();
        log.info("ParallelDataSimulator shut down.");
    }
}
