package ru.yandex.practicum.telemetry.aggregator.service;

import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.WakeupException;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;

import java.time.Duration;
import java.util.List;

@Slf4j
@Component
@RequiredArgsConstructor
public class AggregationStarter {

    private final KafkaConsumer<String, SensorEventAvro> consumer;
    private final KafkaProducer<String, SensorsSnapshotAvro> producer;
    private final SnapshotStorage snapshotStorage;

    @Value("${telemetry.topics.sensors:telemetry.sensors.v1}")
    private String sensorsTopic;

    @Value("${telemetry.topics.snapshots:telemetry.snapshots.v1}")
    private String snapshotsTopic;

    public void start() {
        try {
            consumer.subscribe(List.of(sensorsTopic));
            log.info("Aggregator subscribed to topic {}", sensorsTopic);

            while (true) {
                ConsumerRecords<String, SensorEventAvro> records = consumer.poll(Duration.ofMillis(1000));
                for (ConsumerRecord<String, SensorEventAvro> record : records) {
                    handleRecord(record);
                }
                if (!records.isEmpty()) {
                    consumer.commitSync();
                }
            }
        } catch (WakeupException ignored) {
            // закрываем консьюмер и продюсер в блоке finally
        } catch (Exception e) {
            log.error("Ошибка во время обработки событий от датчиков", e);
        } finally {
            try {
                producer.flush();
                consumer.commitSync();
            } catch (Exception e) {
                log.warn("Не удалось завершить обработку сообщений корректно", e);
            } finally {
                try {
                    log.info("Закрываем консьюмер");
                    consumer.close();
                } finally {
                    log.info("Закрываем продюсер");
                    producer.close();
                }
            }
        }
    }

    private void handleRecord(ConsumerRecord<String, SensorEventAvro> record) {
        SensorEventAvro event = record.value();
        if (event == null) {
            log.warn("Получено пустое событие из топика {}", record.topic());
            return;
        }
        snapshotStorage.updateState(event).ifPresent(snapshot -> sendSnapshot(snapshot));
    }

    private void sendSnapshot(SensorsSnapshotAvro snapshot) {
        ProducerRecord<String, SensorsSnapshotAvro> record = new ProducerRecord<>(
                snapshotsTopic,
                null,
                snapshot.getTimestamp().toEpochMilli(),
                snapshot.getHubId(),
                snapshot
        );
        producer.send(record, (metadata, exception) -> {
            if (exception != null) {
                log.error("Не удалось отправить снапшот для хаба {}", snapshot.getHubId(), exception);
            } else {
                log.debug("Снапшот для хаба {} отправлен в топик {} partition {} offset {}",
                        snapshot.getHubId(), metadata.topic(), metadata.partition(), metadata.offset());
            }
        });
    }

    @PreDestroy
    public void shutdown() {
        consumer.wakeup();
    }
}
