package ru.yandex.practicum.telemetry.analyzer.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.kafka.telemetry.event.DeviceActionAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioConditionAvro;
import ru.yandex.practicum.telemetry.analyzer.model.Action;
import ru.yandex.practicum.telemetry.analyzer.model.ActionType;
import ru.yandex.practicum.telemetry.analyzer.model.Condition;
import ru.yandex.practicum.telemetry.analyzer.model.ConditionOperation;
import ru.yandex.practicum.telemetry.analyzer.model.ConditionType;
import ru.yandex.practicum.telemetry.analyzer.model.Scenario;
import ru.yandex.practicum.telemetry.analyzer.model.ScenarioAction;
import ru.yandex.practicum.telemetry.analyzer.model.ScenarioCondition;
import ru.yandex.practicum.telemetry.analyzer.model.Sensor;
import ru.yandex.practicum.telemetry.analyzer.repository.ActionRepository;
import ru.yandex.practicum.telemetry.analyzer.repository.ConditionRepository;
import ru.yandex.practicum.telemetry.analyzer.repository.ScenarioRepository;
import ru.yandex.practicum.telemetry.analyzer.repository.SensorRepository;

import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;

@Slf4j
@Service
@RequiredArgsConstructor
public class ScenarioService {

    private final ScenarioRepository scenarioRepository;
    private final SensorRepository sensorRepository;
    private final ConditionRepository conditionRepository;
    private final ActionRepository actionRepository;

    @Transactional
    public void addOrUpdateScenario(String hubId, ScenarioAddedEventAvro event) {
        Set<String> sensorIds = collectSensorIds(event);
        Map<String, Sensor> sensors = new HashMap<>();
        for (String sensorId : sensorIds) {
            Sensor sensor = sensorRepository.findByIdAndHubId(sensorId, hubId)
                    .orElseThrow(() -> new IllegalArgumentException(
                            "Датчик " + sensorId + " не найден в хабе " + hubId + " для сценария " + event.getName()));
            sensors.put(sensorId, sensor);
        }

        Scenario scenario = scenarioRepository.findByHubIdAndName(hubId, event.getName())
                .orElseGet(() -> new Scenario(hubId, event.getName()));
        if (scenario.getId() != null) {
            scenario.clearConditionsAndActions();
            scenarioRepository.saveAndFlush(scenario);
        } else {
            scenarioRepository.saveAndFlush(scenario);
        }

        for (ScenarioConditionAvro conditionAvro : event.getConditions()) {
            Sensor sensor = sensors.get(conditionAvro.getSensorId());
            Condition condition = conditionRepository.save(Condition.builder()
                    .type(ConditionType.valueOf(conditionAvro.getType().name()))
                    .operation(ConditionOperation.valueOf(conditionAvro.getOperation().name()))
                    .value(toInteger(conditionAvro.getValue()))
                    .build());
            scenario.addCondition(new ScenarioCondition(scenario, sensor, condition));
        }

        for (DeviceActionAvro actionAvro : event.getActions()) {
            Sensor sensor = sensors.get(actionAvro.getSensorId());
            Action action = actionRepository.save(Action.builder()
                    .type(ActionType.valueOf(actionAvro.getType().name()))
                    .value(actionAvro.getValue() == null ? null : actionAvro.getValue().intValue())
                    .build());
            scenario.addAction(new ScenarioAction(scenario, sensor, action));
        }

        scenarioRepository.saveAndFlush(scenario);
        log.info("Сохранён сценарий {} для хаба {} (условий: {}, действий: {})",
                event.getName(), hubId, event.getConditions().size(), event.getActions().size());
    }

    @Transactional
    public void removeScenario(String hubId, String name) {
        scenarioRepository.findByHubIdAndName(hubId, name).ifPresentOrElse(scenario -> {
            scenarioRepository.delete(scenario);
            log.info("Удалён сценарий {} для хаба {}", name, hubId);
        }, () -> log.debug("Сценарий {} для хаба {} уже удалён или не найден", name, hubId));
    }

    private Set<String> collectSensorIds(ScenarioAddedEventAvro event) {
        Set<String> sensorIds = new LinkedHashSet<>();
        event.getConditions().forEach(condition -> sensorIds.add(condition.getSensorId()));
        event.getActions().forEach(action -> sensorIds.add(action.getSensorId()));
        return sensorIds;
    }

    private Integer toInteger(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof Boolean bool) {
            return bool ? 1 : 0;
        }
        if (value instanceof Number number) {
            return number.intValue();
        }
        throw new IllegalArgumentException("Неподдерживаемый тип значения условия: " + value.getClass().getName());
    }
}
