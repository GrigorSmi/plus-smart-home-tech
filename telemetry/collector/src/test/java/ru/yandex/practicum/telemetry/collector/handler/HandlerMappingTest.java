package ru.yandex.practicum.telemetry.collector.handler;

import com.google.protobuf.Timestamp;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import ru.yandex.practicum.grpc.telemetry.event.ActionTypeProto;
import ru.yandex.practicum.grpc.telemetry.event.ClimateSensorProto;
import ru.yandex.practicum.grpc.telemetry.event.ConditionOperationProto;
import ru.yandex.practicum.grpc.telemetry.event.ConditionTypeProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceAddedEventProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceRemovedEventProto;
import ru.yandex.practicum.grpc.telemetry.event.DeviceTypeProto;
import ru.yandex.practicum.grpc.telemetry.event.HubEventProto;
import ru.yandex.practicum.grpc.telemetry.event.LightSensorProto;
import ru.yandex.practicum.grpc.telemetry.event.MotionSensorProto;
import ru.yandex.practicum.grpc.telemetry.event.ScenarioAddedEventProto;
import ru.yandex.practicum.grpc.telemetry.event.ScenarioConditionProto;
import ru.yandex.practicum.grpc.telemetry.event.ScenarioRemovedEventProto;
import ru.yandex.practicum.grpc.telemetry.event.SensorEventProto;
import ru.yandex.practicum.grpc.telemetry.event.SwitchSensorProto;
import ru.yandex.practicum.grpc.telemetry.event.TemperatureSensorProto;
import ru.yandex.practicum.kafka.telemetry.event.ActionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.ClimateSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionOperationAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceActionAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.LightSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.MotionSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioConditionAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SwitchSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.TemperatureSensorAvro;
import ru.yandex.practicum.telemetry.collector.service.CollectorService;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.verify;

@ExtendWith(MockitoExtension.class)
class HandlerMappingTest {

    private static final Instant TIMESTAMP = Instant.parse("2026-12-23T10:30:00.123Z");

    @Mock
    private CollectorService collectorService;

    private SensorEventProto.Builder sensorEvent;

    @BeforeEach
    void setUp() {
        sensorEvent = SensorEventProto.newBuilder()
                .setId("sensor-1")
                .setHubId("hub-1")
                .setTimestamp(Timestamp.newBuilder()
                        .setSeconds(TIMESTAMP.getEpochSecond())
                        .setNanos(TIMESTAMP.getNano()));
    }

    @Test
    void shouldMapAllSensorHandlersToAvro() {
        new MotionSensorEventHandler(collectorService).handle(sensorEvent
                .setMotionSensor(MotionSensorProto.newBuilder()
                        .setLinkQuality(80).setMotion(true).setVoltage(220))
                .build());
        SensorEventAvro motionEvent = captureSensorEvent();
        assertEquals("sensor-1", motionEvent.getId());
        assertEquals("hub-1", motionEvent.getHubId());
        assertEquals(TIMESTAMP, motionEvent.getTimestamp());
        MotionSensorAvro motion = assertInstanceOf(MotionSensorAvro.class, motionEvent.getPayload());
        assertEquals(80, motion.getLinkQuality());
        assertEquals(true, motion.getMotion());
        assertEquals(220, motion.getVoltage());

        clearInvocations(collectorService);
        new TemperatureSensorEventHandler(collectorService).handle(sensorEvent
                .clearMotionSensor()
                .setTemperatureSensor(TemperatureSensorProto.newBuilder()
                        .setTemperatureC(21).setTemperatureF(70))
                .build());
        TemperatureSensorAvro temperature = assertInstanceOf(TemperatureSensorAvro.class,
                captureSensorEvent().getPayload());
        assertEquals(21, temperature.getTemperatureC());
        assertEquals(70, temperature.getTemperatureF());

        clearInvocations(collectorService);
        new LightSensorEventHandler(collectorService).handle(sensorEvent
                .clearTemperatureSensor()
                .setLightSensor(LightSensorProto.newBuilder()
                        .setLinkQuality(75).setLuminosity(59))
                .build());
        LightSensorAvro light = assertInstanceOf(LightSensorAvro.class,
                captureSensorEvent().getPayload());
        assertEquals(75, light.getLinkQuality());
        assertEquals(59, light.getLuminosity());

        clearInvocations(collectorService);
        new ClimateSensorEventHandler(collectorService).handle(sensorEvent
                .clearLightSensor()
                .setClimateSensor(ClimateSensorProto.newBuilder()
                        .setTemperatureC(21).setHumidity(45).setCo2Level(600))
                .build());
        ClimateSensorAvro climate = assertInstanceOf(ClimateSensorAvro.class,
                captureSensorEvent().getPayload());
        assertEquals(21, climate.getTemperatureC());
        assertEquals(45, climate.getHumidity());
        assertEquals(600, climate.getCo2Level());

        clearInvocations(collectorService);
        new SwitchSensorEventHandler(collectorService).handle(sensorEvent
                .clearClimateSensor()
                .setSwitchSensor(SwitchSensorProto.newBuilder().setState(true))
                .build());
        SwitchSensorAvro sw = assertInstanceOf(SwitchSensorAvro.class,
                captureSensorEvent().getPayload());
        assertEquals(true, sw.getState());
    }

    @Test
    void shouldMapDeviceAddedAndRemovedHandlers() {
        HubEventProto deviceAdded = hubEvent()
                .setDeviceAdded(DeviceAddedEventProto.newBuilder()
                        .setId("motion-1")
                        .setType(DeviceTypeProto.MOTION_SENSOR))
                .build();
        new DeviceAddedEventHandler(collectorService).handle(deviceAdded);
        HubEventAvro addedEvent = captureHubEvent();
        assertEquals("hub-1", addedEvent.getHubId());
        assertEquals(TIMESTAMP, addedEvent.getTimestamp());
        DeviceAddedEventAvro added = assertInstanceOf(DeviceAddedEventAvro.class, addedEvent.getPayload());
        assertEquals("motion-1", added.getId());
        assertEquals(DeviceTypeAvro.MOTION_SENSOR, added.getType());

        clearInvocations(collectorService);
        HubEventProto deviceRemoved = hubEvent()
                .setDeviceRemoved(DeviceRemovedEventProto.newBuilder().setId("device-1"))
                .build();
        new DeviceRemovedEventHandler(collectorService).handle(deviceRemoved);
        DeviceRemovedEventAvro removed = assertInstanceOf(DeviceRemovedEventAvro.class,
                captureHubEvent().getPayload());
        assertEquals("device-1", removed.getId());
    }

    @Test
    void shouldMapScenarioAddedHandler() {
        ScenarioAddedEventProto scenario = ScenarioAddedEventProto.newBuilder()
                .setName("Scenario")
                .addCondition(ScenarioConditionProto.newBuilder()
                        .setSensorId("motion-1")
                        .setType(ConditionTypeProto.MOTION)
                        .setOperation(ConditionOperationProto.EQUALS)
                        .setIntValue(1))
                .addCondition(ScenarioConditionProto.newBuilder()
                        .setSensorId("switch-1")
                        .setType(ConditionTypeProto.SWITCH)
                        .setOperation(ConditionOperationProto.EQUALS)
                        .setBoolValue(true))
                .addCondition(ScenarioConditionProto.newBuilder()
                        .setSensorId("temp-1")
                        .setType(ConditionTypeProto.TEMPERATURE)
                        .setOperation(ConditionOperationProto.LOWER_THAN))
                .addAction(DeviceActionProto.newBuilder()
                        .setSensorId("lamp-1")
                        .setType(ActionTypeProto.ACTIVATE))
                .addAction(DeviceActionProto.newBuilder()
                        .setSensorId("dimmer-1")
                        .setType(ActionTypeProto.SET_VALUE)
                        .setValue(80))
                .build();

        new ScenarioAddedEventHandler(collectorService).handle(
                hubEvent().setScenarioAdded(scenario).build());

        ScenarioAddedEventAvro payload = assertInstanceOf(ScenarioAddedEventAvro.class,
                captureHubEvent().getPayload());
        assertEquals("Scenario", payload.getName());
        assertEquals(3, payload.getConditions().size());
        ScenarioConditionAvro first = payload.getConditions().get(0);
        assertEquals("motion-1", first.getSensorId());
        assertEquals(ConditionTypeAvro.MOTION, first.getType());
        assertEquals(ConditionOperationAvro.EQUALS, first.getOperation());
        assertEquals(1, first.getValue());
        assertEquals(true, payload.getConditions().get(1).getValue());
        assertNull(payload.getConditions().get(2).getValue());

        assertEquals(2, payload.getActions().size());
        DeviceActionAvro action1 = payload.getActions().get(0);
        assertEquals("lamp-1", action1.getSensorId());
        assertEquals(ActionTypeAvro.ACTIVATE, action1.getType());
        assertNull(action1.getValue());
        DeviceActionAvro action2 = payload.getActions().get(1);
        assertEquals("dimmer-1", action2.getSensorId());
        assertEquals(ActionTypeAvro.SET_VALUE, action2.getType());
        assertEquals(80, action2.getValue());
    }

    @Test
    void shouldMapScenarioRemovedHandler() {
        new ScenarioRemovedEventHandler(collectorService).handle(hubEvent()
                .setScenarioRemoved(ScenarioRemovedEventProto.newBuilder().setName("Scenario"))
                .build());

        ScenarioRemovedEventAvro payload = assertInstanceOf(ScenarioRemovedEventAvro.class,
                captureHubEvent().getPayload());
        assertEquals("Scenario", payload.getName());
    }

    private HubEventProto.Builder hubEvent() {
        return HubEventProto.newBuilder()
                .setHubId("hub-1")
                .setTimestamp(Timestamp.newBuilder()
                        .setSeconds(TIMESTAMP.getEpochSecond())
                        .setNanos(TIMESTAMP.getNano()));
    }

    private SensorEventAvro captureSensorEvent() {
        ArgumentCaptor<SensorEventAvro> captor = ArgumentCaptor.forClass(SensorEventAvro.class);
        verify(collectorService).collectSensorEvent(captor.capture());
        return captor.getValue();
    }

    private HubEventAvro captureHubEvent() {
        ArgumentCaptor<HubEventAvro> captor = ArgumentCaptor.forClass(HubEventAvro.class);
        verify(collectorService).collectHubEvent(captor.capture());
        return captor.getValue();
    }
}
