package ru.yandex.practicum.telemetry.analyzer.kafka;

import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.telemetry.analyzer.service.ScenarioAnalysisService;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

@Slf4j
@Component
public class SnapshotProcessor implements Runnable {

    private final KafkaConsumer<String, SensorsSnapshotAvro> consumer;
    private final ScenarioAnalysisService scenarioAnalysisService;
    private final AtomicBoolean closed = new AtomicBoolean(false);

    @Value("${kafka.snapshot-consumer.topic:telemetry.snapshots.v1}")
    private String topic;

    @Value("${kafka.snapshot-consumer.poll-timeout-ms:1000}")
    private long pollTimeoutMs;

    public SnapshotProcessor(
            @Qualifier("snapshotConsumer") KafkaConsumer<String, SensorsSnapshotAvro> consumer,
            ScenarioAnalysisService scenarioAnalysisService) {
        this.consumer = consumer;
        this.scenarioAnalysisService = scenarioAnalysisService;
    }

    @Override
    public void run() {
        try {
            consumer.subscribe(List.of(topic));
            log.info("SnapshotProcessor подписан на топик {}", topic);

            while (true) {
                ConsumerRecords<String, SensorsSnapshotAvro> records = consumer.poll(Duration.ofMillis(pollTimeoutMs));
                for (ConsumerRecord<String, SensorsSnapshotAvro> record : records) {
                    process(record);
                }
            }
        } catch (WakeupException ignored) {
            log.info("Получен сигнал остановки SnapshotProcessor");
        } catch (RuntimeException e) {
            log.error("Ошибка во время обработки снапшотов", e);
            throw e;
        } finally {
            closed.set(true);
            consumer.close();
            log.info("SnapshotProcessor остановлен");
        }
    }

    private void process(ConsumerRecord<String, SensorsSnapshotAvro> record) {
        SensorsSnapshotAvro snapshot = record.value();
        if (snapshot == null) {
            log.warn("Получен пустой снапшот");
        } else {
            scenarioAnalysisService.analyze(snapshot);
        }
        TopicPartition partition = new TopicPartition(record.topic(), record.partition());
        consumer.commitSync(Map.of(partition, new OffsetAndMetadata(record.offset() + 1)));
    }

    @PreDestroy
    public void shutdown() {
        if (closed.get()) {
            return;
        }
        try {
            consumer.wakeup();
        } catch (IllegalStateException e) {
            log.debug("Snapshot-консьюмер уже закрыт, сигнал остановки не требуется");
        }
    }
}
