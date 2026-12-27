package ru.yandex.practicum.telemetry.analyzer.kafka;

import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.telemetry.analyzer.service.ScenarioAnalysisService;

import java.time.Duration;
import java.util.List;

@Slf4j
@Component
public class SnapshotProcessor {

    private final KafkaConsumer<String, SensorsSnapshotAvro> consumer;
    private final ScenarioAnalysisService scenarioAnalysisService;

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

    public void start() {
        try {
            consumer.subscribe(List.of(topic));
            log.info("SnapshotProcessor подписан на топик {}", topic);

            while (true) {
                ConsumerRecords<String, SensorsSnapshotAvro> records = consumer.poll(Duration.ofMillis(pollTimeoutMs));
                for (ConsumerRecord<String, SensorsSnapshotAvro> record : records) {
                    process(record.value());
                }
                if (!records.isEmpty()) {
                    try {
                        consumer.commitSync();
                    } catch (Exception e) {
                        log.error("Не удалось зафиксировать смещения после обработки снапшотов", e);
                    }
                }
            }
        } catch (WakeupException ignored) {
            log.info("Получен сигнал остановки SnapshotProcessor");
        } catch (Exception e) {
            log.error("Ошибка во время обработки снапшотов", e);
        } finally {
            try {
                consumer.commitSync();
            } catch (Exception e) {
                log.warn("Не удалось зафиксировать смещения snapshot-консьюмера при остановке", e);
            } finally {
                consumer.close();
                log.info("SnapshotProcessor остановлен");
            }
        }
    }

    private void process(SensorsSnapshotAvro snapshot) {
        if (snapshot == null) {
            log.warn("Получен пустой снапшот");
            return;
        }
        try {
            scenarioAnalysisService.analyze(snapshot);
        } catch (Exception e) {
            log.error("Не удалось проанализировать снапшот для хаба {}", snapshot.getHubId(), e);
        }
    }

    @PreDestroy
    public void shutdown() {
        consumer.wakeup();
    }
}
