package com.paranietharan.ingestionservice.service;

import com.paranietharan.ingestionservice.dto.EnergyUsageDto;
import com.paranietharan.kafka.event.EnergyUsageEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.Instant;

@Service
@Slf4j
public class IngestionService {

    private final KafkaTemplate <String, EnergyUsageEvent> kafkaTemplate;

    public IngestionService(KafkaTemplate<String, EnergyUsageEvent> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void ingestEnergyUsage(EnergyUsageDto input) {
        // Convert DTO to Event
        EnergyUsageEvent event = EnergyUsageEvent.builder()
                .deviceId(input.deviceId())
                .energyConsumed(input.energyConsumed())
                .timestamp(input.timestamp())
                .build();

        // Send to Kafka Topic (uses spring.kafka.template.default-topic from .env)
        kafkaTemplate.sendDefault(event);
        log.info("Ingested Energy Usage Event: {}", event);
    }
}
