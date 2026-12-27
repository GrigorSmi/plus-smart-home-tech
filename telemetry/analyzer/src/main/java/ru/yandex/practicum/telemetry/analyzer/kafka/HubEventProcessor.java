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
import ru.yandex.practicum.kafka.telemetry.event.DeviceAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioRemovedEventAvro;
import ru.yandex.practicum.telemetry.analyzer.service.ScenarioService;
import ru.yandex.practicum.telemetry.analyzer.service.SensorService;

import java.time.Duration;
import java.util.List;

@Slf4j
@Component
public class HubEventProcessor implements Runnable {

    private final KafkaConsumer<String, HubEventAvro> consumer;
    private final SensorService sensorService;
    private final ScenarioService scenarioService;

    @Value("${kafka.hub-consumer.topic:telemetry.hubs.v1}")
    private String topic;

    @Value("${kafka.hub-consumer.poll-timeout-ms:1000}")
    private long pollTimeoutMs;

    public HubEventProcessor(
            @Qualifier("hubEventConsumer") KafkaConsumer<String, HubEventAvro> consumer,
            SensorService sensorService,
            ScenarioService scenarioService) {
        this.consumer = consumer;
        this.sensorService = sensorService;
        this.scenarioService = scenarioService;
    }

    @Override
    public void run() {
        try {
            consumer.subscribe(List.of(topic));
            log.info("HubEventProcessor подписан на топик {}", topic);

            while (true) {
                ConsumerRecords<String, HubEventAvro> records = consumer.poll(Duration.ofMillis(pollTimeoutMs));
                for (ConsumerRecord<String, HubEventAvro> record : records) {
                    process(record.value());
                }
            }
        } catch (WakeupException ignored) {
            log.info("Получен сигнал остановки HubEventProcessor");
        } catch (Exception e) {
            log.error("Ошибка во время обработки событий хабов", e);
        } finally {
            try {
                consumer.commitSync();
            } catch (Exception e) {
                log.warn("Не удалось зафиксировать смещения hub-консьюмера", e);
            } finally {
                consumer.close();
                log.info("HubEventProcessor остановлен");
            }
        }
    }

    private void process(HubEventAvro event) {
        if (event == null) {
            log.warn("Получено пустое hub-событие");
            return;
        }
        try {
            Object payload = event.getPayload();
            if (payload instanceof DeviceAddedEventAvro deviceAdded) {
                sensorService.addSensor(event.getHubId(), deviceAdded.getId());
            } else if (payload instanceof DeviceRemovedEventAvro deviceRemoved) {
                sensorService.removeSensor(deviceRemoved.getId());
            } else if (payload instanceof ScenarioAddedEventAvro scenarioAdded) {
                scenarioService.addOrUpdateScenario(event.getHubId(), scenarioAdded);
            } else if (payload instanceof ScenarioRemovedEventAvro scenarioRemoved) {
                scenarioService.removeScenario(event.getHubId(), scenarioRemoved.getName());
            } else {
                log.warn("Неизвестный тип hub-события: {}", payload);
            }
        } catch (Exception e) {
            log.error("Не удалось обработать hub-событие для хаба {}", event.getHubId(), e);
        }
    }

    @PreDestroy
    public void shutdown() {
        consumer.wakeup();
    }
}
