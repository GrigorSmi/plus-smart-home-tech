package ru.yandex.practicum.telemetry.analyzer.service;

import org.junit.jupiter.api.Test;
import ru.yandex.practicum.grpc.telemetry.event.ActionTypeProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionRequest;
import ru.yandex.practicum.kafka.telemetry.event.ClimateSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.LightSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.MotionSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorStateAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.kafka.telemetry.event.SwitchSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.TemperatureSensorAvro;
import ru.yandex.practicum.telemetry.analyzer.model.Action;
import ru.yandex.practicum.telemetry.analyzer.model.ActionType;
import ru.yandex.practicum.telemetry.analyzer.model.Condition;
import ru.yandex.practicum.telemetry.analyzer.model.ConditionOperation;
import ru.yandex.practicum.telemetry.analyzer.model.ConditionType;
import ru.yandex.practicum.telemetry.analyzer.model.Scenario;
import ru.yandex.practicum.telemetry.analyzer.model.ScenarioAction;
import ru.yandex.practicum.telemetry.analyzer.model.ScenarioCondition;
import ru.yandex.practicum.telemetry.analyzer.model.Sensor;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ScenarioEvaluatorTest {

    private static final Instant NOW = Instant.parse("2026-12-27T10:00:00Z");

    private final ScenarioEvaluator evaluator = new ScenarioEvaluator();

    @Test
    void shouldSendActionWhenTemperatureIsLowerThanCondition() {
        Scenario scenario = scenario(ConditionType.TEMPERATURE, ConditionOperation.LOWER_THAN, 15,
                ActionType.ACTIVATE, null);
        SensorsSnapshotAvro snapshot = snapshot(Map.of("sensor-1", state(
                TemperatureSensorAvro.newBuilder().setTemperatureC(10).setTemperatureF(50).build())));

        List<DeviceActionRequest> requests = evaluator.evaluate(scenario, snapshot);

        assertEquals(1, requests.size());
        DeviceActionRequest request = requests.get(0);
        assertEquals("hub-1", request.getHubId());
        assertEquals("scenario-1", request.getScenarioName());
        assertEquals("device-1", request.getAction().getSensorId());
        assertEquals(ActionTypeProto.ACTIVATE, request.getAction().getType());
        assertFalse(request.getAction().hasValue());
        assertTrue(request.hasTimestamp());
    }

    @Test
    void shouldSendActionWithValueWhenClimateTemperatureIsGreaterThanCondition() {
        Scenario scenario = scenario(ConditionType.TEMPERATURE, ConditionOperation.GREATER_THAN, 25,
                ActionType.SET_VALUE, 20);
        SensorsSnapshotAvro snapshot = snapshot(Map.of("sensor-1", state(
                ClimateSensorAvro.newBuilder()
                        .setTemperatureC(30)
                        .setHumidity(50)
                        .setCo2Level(700)
                        .build())));

        List<DeviceActionRequest> requests = evaluator.evaluate(scenario, snapshot);

        assertEquals(1, requests.size());
        assertEquals(ActionTypeProto.SET_VALUE, requests.get(0).getAction().getType());
        assertEquals(20, requests.get(0).getAction().getValue());
    }

    @Test
    void shouldNotSendActionWhenConditionIsNotMatched() {
        Scenario scenario = scenario(ConditionType.TEMPERATURE, ConditionOperation.LOWER_THAN, 15,
                ActionType.ACTIVATE, null);
        SensorsSnapshotAvro snapshot = snapshot(Map.of("sensor-1", state(
                ClimateSensorAvro.newBuilder()
                        .setTemperatureC(20)
                        .setHumidity(50)
                        .setCo2Level(700)
                        .build())));

        assertTrue(evaluator.evaluate(scenario, snapshot).isEmpty());
    }

    @Test
    void shouldEvaluateBooleanConditionsAndEquality() {
        Scenario scenario = scenario(ConditionType.SWITCH, ConditionOperation.EQUALS, 1,
                ActionType.INVERSE, null);
        SensorsSnapshotAvro snapshot = snapshot(Map.of("sensor-1", state(
                SwitchSensorAvro.newBuilder().setState(true).build())));

        List<DeviceActionRequest> requests = evaluator.evaluate(scenario, snapshot);

        assertEquals(1, requests.size());
        assertEquals(ActionTypeProto.INVERSE, requests.get(0).getAction().getType());
    }

    @Test
    void shouldEvaluateMotionAndLuminosityConditions() {
        Scenario motionScenario = scenario(ConditionType.MOTION, ConditionOperation.EQUALS, 1,
                ActionType.DEACTIVATE, null);
        SensorsSnapshotAvro motionSnapshot = snapshot(Map.of("sensor-1", state(
                MotionSensorAvro.newBuilder().setLinkQuality(80).setMotion(true).setVoltage(220).build())));
        assertEquals(1, evaluator.evaluate(motionScenario, motionSnapshot).size());

        Scenario lightScenario = scenario(ConditionType.LUMINOSITY, ConditionOperation.GREATER_THAN, 50,
                ActionType.ACTIVATE, null);
        SensorsSnapshotAvro lightSnapshot = snapshot(Map.of("sensor-1", state(
                LightSensorAvro.newBuilder().setLinkQuality(80).setLuminosity(75).build())));
        assertEquals(1, evaluator.evaluate(lightScenario, lightSnapshot).size());
    }

    @Test
    void shouldReturnEmptyWhenSensorIsMissingOrScenarioHasNoConditions() {
        Scenario scenario = scenario(ConditionType.TEMPERATURE, ConditionOperation.LOWER_THAN, 15,
                ActionType.ACTIVATE, null);
        SensorsSnapshotAvro emptySnapshot = snapshot(Map.of());

        assertTrue(evaluator.evaluate(scenario, emptySnapshot).isEmpty());

        Scenario withoutConditions = new Scenario("hub-1", "empty");
        withoutConditions.setId(2L);
        assertTrue(evaluator.evaluate(withoutConditions, emptySnapshot).isEmpty());
    }

    private Scenario scenario(ConditionType type, ConditionOperation operation, int value,
                              ActionType actionType, Integer actionValue) {
        Sensor conditionSensor = Sensor.builder().id("sensor-1").hubId("hub-1").build();
        Sensor actionSensor = Sensor.builder().id("device-1").hubId("hub-1").build();
        Scenario scenario = new Scenario("hub-1", "scenario-1");
        scenario.setId(1L);

        Condition condition = Condition.builder()
                .id(10L)
                .type(type)
                .operation(operation)
                .value(value)
                .build();
        scenario.addCondition(new ScenarioCondition(scenario, conditionSensor, condition));

        Action action = Action.builder()
                .id(20L)
                .type(actionType)
                .value(actionValue)
                .build();
        scenario.addAction(new ScenarioAction(scenario, actionSensor, action));
        return scenario;
    }

    private SensorStateAvro state(Object data) {
        return SensorStateAvro.newBuilder()
                .setTimestamp(NOW)
                .setData(data)
                .build();
    }

    private SensorsSnapshotAvro snapshot(Map<String, SensorStateAvro> sensorsState) {
        return SensorsSnapshotAvro.newBuilder()
                .setHubId("hub-1")
                .setTimestamp(NOW)
                .setSensorsState(sensorsState)
                .build();
    }
}
