package ru.yandex.practicum.telemetry.collector.service;

import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.avro.specific.SpecificRecordBase;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;

import java.time.Instant;

@Slf4j
@Service
@RequiredArgsConstructor
public class CollectorService {

    private final KafkaProducer<String, SpecificRecordBase> kafkaProducer;

    @Value("${telemetry.topics.sensors:telemetry.sensors.v1}")
    private String sensorsTopic;

    @Value("${telemetry.topics.hubs:telemetry.hubs.v1}")
    private String hubsTopic;

    public void collectSensorEvent(SensorEventAvro event) {
        send(sensorsTopic, event.getHubId(), event.getTimestamp(), event);
    }

    public void collectHubEvent(HubEventAvro event) {
        send(hubsTopic, event.getHubId(), event.getTimestamp(), event);
    }

    private void send(String topic, String key, Instant timestamp, SpecificRecordBase value) {
        ProducerRecord<String, SpecificRecordBase> record =
                new ProducerRecord<>(topic, null, timestamp.toEpochMilli(), key, value);
        kafkaProducer.send(record, (metadata, exception) -> {
            if (exception != null) {
                log.error("Failed to send event to topic {} with key {}", topic, key, exception);
            } else {
                log.debug("Event sent to topic {} partition {} offset {} with key {}",
                        metadata.topic(), metadata.partition(), metadata.offset(), key);
            }
        });
    }

    @PreDestroy
    public void shutdown() {
        kafkaProducer.flush();
        kafkaProducer.close();
    }
}
