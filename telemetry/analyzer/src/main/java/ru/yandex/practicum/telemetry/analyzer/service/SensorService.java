package ru.yandex.practicum.telemetry.analyzer.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.telemetry.analyzer.model.ScenarioAction;
import ru.yandex.practicum.telemetry.analyzer.model.ScenarioCondition;
import ru.yandex.practicum.telemetry.analyzer.model.Sensor;
import ru.yandex.practicum.telemetry.analyzer.repository.ScenarioActionRepository;
import ru.yandex.practicum.telemetry.analyzer.repository.ScenarioConditionRepository;
import ru.yandex.practicum.telemetry.analyzer.repository.SensorRepository;

import java.util.List;

@Slf4j
@Service
@RequiredArgsConstructor
public class SensorService {

    private final SensorRepository sensorRepository;
    private final ScenarioConditionRepository scenarioConditionRepository;
    private final ScenarioActionRepository scenarioActionRepository;

    @Transactional
    public void addSensor(String hubId, String sensorId) {
        sensorRepository.findById(sensorId).ifPresentOrElse(existing -> {
            if (!existing.getHubId().equals(hubId)) {
                log.warn("Датчик {} уже зарегистрирован в другом хабе {}", sensorId, existing.getHubId());
            } else {
                log.debug("Датчик {} уже зарегистрирован в хабе {}", sensorId, hubId);
            }
        }, () -> {
            sensorRepository.saveAndFlush(Sensor.builder()
                    .id(sensorId)
                    .hubId(hubId)
                    .build());
            log.info("Добавлен датчик {} в хаб {}", sensorId, hubId);
        });
    }

    @Transactional
    public void removeSensor(String sensorId) {
        if (!sensorRepository.existsById(sensorId)) {
            log.debug("Датчик {} уже удалён или не найден", sensorId);
            return;
        }

        List<ScenarioCondition> conditions = scenarioConditionRepository.findAllBySensorId(sensorId);
        if (!conditions.isEmpty()) {
            scenarioConditionRepository.deleteAll(conditions);
        }

        List<ScenarioAction> actions = scenarioActionRepository.findAllBySensorId(sensorId);
        if (!actions.isEmpty()) {
            scenarioActionRepository.deleteAll(actions);
        }

        scenarioConditionRepository.flush();
        sensorRepository.deleteById(sensorId);
        log.info("Удалён датчик {} вместе со связями в сценариях", sensorId);
    }
}
