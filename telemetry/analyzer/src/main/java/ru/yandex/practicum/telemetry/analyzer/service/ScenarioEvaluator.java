package ru.yandex.practicum.telemetry.analyzer.service;

import com.google.protobuf.Timestamp;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.grpc.telemetry.event.ActionTypeProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionRequest;
import ru.yandex.practicum.kafka.telemetry.event.ClimateSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.LightSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.MotionSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorStateAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.kafka.telemetry.event.SwitchSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.TemperatureSensorAvro;
import ru.yandex.practicum.telemetry.analyzer.model.Action;
import ru.yandex.practicum.telemetry.analyzer.model.Condition;
import ru.yandex.practicum.telemetry.analyzer.model.ConditionOperation;
import ru.yandex.practicum.telemetry.analyzer.model.ConditionType;
import ru.yandex.practicum.telemetry.analyzer.model.Scenario;
import ru.yandex.practicum.telemetry.analyzer.model.ScenarioAction;
import ru.yandex.practicum.telemetry.analyzer.model.ScenarioCondition;

import java.time.Instant;
import java.util.List;
import java.util.Map;

@Component
public class ScenarioEvaluator {

    public List<DeviceActionRequest> evaluate(Scenario scenario, SensorsSnapshotAvro snapshot) {
        if (scenario.getConditions().isEmpty()) {
            return List.of();
        }
        Map<String, SensorStateAvro> sensorsState = snapshot.getSensorsState();
        boolean matched = scenario.getConditions().stream()
                .allMatch(condition -> matches(condition, sensorsState));
        if (!matched) {
            return List.of();
        }
        Timestamp timestamp = toProtoTimestamp(Instant.now());
        return scenario.getActions().stream()
                .map(scenarioAction -> toActionRequest(snapshot.getHubId(), scenario.getName(), scenarioAction, timestamp))
                .toList();
    }

    private boolean matches(ScenarioCondition scenarioCondition, Map<String, SensorStateAvro> sensorsState) {
        String sensorId = scenarioCondition.getSensor().getId();
        SensorStateAvro sensorState = sensorsState.get(sensorId);
        if (sensorState == null) {
            return false;
        }
        Condition condition = scenarioCondition.getCondition();
        Integer sensorValue = extractValue(condition.getType(), sensorState.getData());
        return compare(sensorValue, condition.getOperation(), condition.getValue());
    }

    private Integer extractValue(ConditionType type, Object data) {
        if (data == null) {
            return null;
        }
        return switch (type) {
            case MOTION -> data instanceof MotionSensorAvro motion ? toInteger(motion.getMotion()) : null;
            case LUMINOSITY -> data instanceof LightSensorAvro light ? light.getLuminosity() : null;
            case SWITCH -> data instanceof SwitchSensorAvro sw ? toInteger(sw.getState()) : null;
            case TEMPERATURE -> extractTemperature(data);
            case CO2LEVEL -> data instanceof ClimateSensorAvro climate ? climate.getCo2Level() : null;
            case HUMIDITY -> data instanceof ClimateSensorAvro climate ? climate.getHumidity() : null;
        };
    }

    private Integer extractTemperature(Object data) {
        if (data instanceof TemperatureSensorAvro temperature) {
            return temperature.getTemperatureC();
        }
        if (data instanceof ClimateSensorAvro climate) {
            return climate.getTemperatureC();
        }
        return null;
    }

    private boolean compare(Integer sensorValue, ConditionOperation operation, Integer conditionValue) {
        if (sensorValue == null || conditionValue == null) {
            return false;
        }
        return switch (operation) {
            case EQUALS -> sensorValue.intValue() == conditionValue.intValue();
            case GREATER_THAN -> sensorValue > conditionValue;
            case LOWER_THAN -> sensorValue < conditionValue;
        };
    }

    private DeviceActionRequest toActionRequest(String hubId, String scenarioName,
                                                ScenarioAction scenarioAction, Timestamp timestamp) {
        Action action = scenarioAction.getAction();
        DeviceActionProto.Builder actionBuilder = DeviceActionProto.newBuilder()
                .setSensorId(scenarioAction.getSensor().getId())
                .setType(ActionTypeProto.valueOf(action.getType().name()));
        if (action.getValue() != null) {
            actionBuilder.setValue(action.getValue());
        }
        return DeviceActionRequest.newBuilder()
                .setHubId(hubId)
                .setScenarioName(scenarioName)
                .setAction(actionBuilder.build())
                .setTimestamp(timestamp)
                .build();
    }

    private Integer toInteger(boolean value) {
        return value ? 1 : 0;
    }

    private Timestamp toProtoTimestamp(Instant instant) {
        return Timestamp.newBuilder()
                .setSeconds(instant.getEpochSecond())
                .setNanos(instant.getNano())
                .build();
    }
}
