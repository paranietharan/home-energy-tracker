package com.paranietharan.usageservice.service;

import com.paranietharan.usageservice.config.InfluxDBConfig;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import com.paranietharan.kafka.event.EnergyUsageEvent;

@Service
@Slf4j
public class UsageService {

    private InfluxDBConfig influxDBConfig;

    public UsageService(InfluxDBConfig influxDBConfig) {
        this.influxDBConfig = influxDBConfig;
    }

    @KafkaListener(topics = "energy-usage", groupId = "usage-service")
    public void energyUsageEvent(EnergyUsageEvent event){
        log.info("Received energy usage event: {}", event);
    }
}
