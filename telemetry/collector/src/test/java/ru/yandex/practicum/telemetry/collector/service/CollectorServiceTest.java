package ru.yandex.practicum.telemetry.collector.service;

import org.apache.avro.specific.SpecificRecordBase;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.test.util.ReflectionTestUtils;
import ru.yandex.practicum.kafka.telemetry.event.ActionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.ClimateSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionOperationAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro;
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
import ru.yandex.practicum.telemetry.collector.model.ActionType;
import ru.yandex.practicum.telemetry.collector.model.ClimateSensorEvent;
import ru.yandex.practicum.telemetry.collector.model.ConditionOperation;
import ru.yandex.practicum.telemetry.collector.model.ConditionType;
import ru.yandex.practicum.telemetry.collector.model.DeviceAction;
import ru.yandex.practicum.telemetry.collector.model.DeviceAddedEvent;
import ru.yandex.practicum.telemetry.collector.model.DeviceRemovedEvent;
import ru.yandex.practicum.telemetry.collector.model.DeviceType;
import ru.yandex.practicum.telemetry.collector.model.LightSensorEvent;
import ru.yandex.practicum.telemetry.collector.model.MotionSensorEvent;
import ru.yandex.practicum.telemetry.collector.model.ScenarioAddedEvent;
import ru.yandex.practicum.telemetry.collector.model.ScenarioCondition;
import ru.yandex.practicum.telemetry.collector.model.ScenarioRemovedEvent;
import ru.yandex.practicum.telemetry.collector.model.SwitchSensorEvent;
import ru.yandex.practicum.telemetry.collector.model.TemperatureSensorEvent;

import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

@ExtendWith(MockitoExtension.class)
class CollectorServiceTest {

    @Mock
    private KafkaProducer<String, SpecificRecordBase> kafkaProducer;

    private CollectorService service;

    @BeforeEach
    void setUp() {
        service = new CollectorService(kafkaProducer);
        ReflectionTestUtils.setField(service, "sensorsTopic", "telemetry.sensors.v1");
        ReflectionTestUtils.setField(service, "hubsTopic", "telemetry.hubs.v1");
    }

    @Test
    void shouldMapClimateSensorEventToAvroAndSendToSensorsTopic() {
        ClimateSensorEvent event = new ClimateSensorEvent();
        event.setId("climate-1");
        event.setHubId("hub-1");
        event.setTimestamp(Instant.parse("2024-08-06T15:11:24.157Z"));
        event.setTemperatureC(21);
        event.setHumidity(45);
        event.setCo2Level(600);

        service.collectSensorEvent(event);

        Sent sent = captureSent();
        assertEquals("telemetry.sensors.v1", sent.topic());
        assertEquals(Instant.parse("2024-08-06T15:11:24.157Z").toEpochMilli(), sent.timestamp().longValue());
        assertEquals("hub-1", sent.key());
        SensorEventAvro avro = assertInstanceOf(SensorEventAvro.class, sent.value());
        assertEquals("climate-1", avro.getId());
        assertEquals("hub-1", avro.getHubId());
        assertEquals(Instant.parse("2024-08-06T15:11:24.157Z"), avro.getTimestamp());
        ClimateSensorAvro payload = assertInstanceOf(ClimateSensorAvro.class, avro.getPayload());
        assertEquals(21, payload.getTemperatureC());
        assertEquals(45, payload.getHumidity());
        assertEquals(600, payload.getCo2Level());
    }

    @Test
    void shouldMapAllSensorPayloads() {
        LightSensorEvent light = new LightSensorEvent();
        light.setId("light-1");
        light.setHubId("hub-1");
        light.setLinkQuality(75);
        light.setLuminosity(59);
        service.collectSensorEvent(light);
        Sent lightSent = captureSent();
        assertEquals("telemetry.sensors.v1", lightSent.topic());
        LightSensorAvro lightPayload = assertInstanceOf(LightSensorAvro.class,
                ((SensorEventAvro) lightSent.value()).getPayload());
        assertEquals(75, lightPayload.getLinkQuality());
        assertEquals(59, lightPayload.getLuminosity());

        clearInvocations(kafkaProducer);
        MotionSensorEvent motion = new MotionSensorEvent();
        motion.setId("motion-1");
        motion.setHubId("hub-1");
        motion.setLinkQuality(80);
        motion.setMotion(true);
        motion.setVoltage(12);
        service.collectSensorEvent(motion);
        MotionSensorAvro motionPayload = assertInstanceOf(MotionSensorAvro.class,
                ((SensorEventAvro) captureSent().value()).getPayload());
        assertEquals(80, motionPayload.getLinkQuality());
        assertEquals(true, motionPayload.getMotion());
        assertEquals(12, motionPayload.getVoltage());

        clearInvocations(kafkaProducer);
        SwitchSensorEvent sw = new SwitchSensorEvent();
        sw.setId("switch-1");
        sw.setHubId("hub-1");
        sw.setState(true);
        service.collectSensorEvent(sw);
        SwitchSensorAvro switchPayload = assertInstanceOf(SwitchSensorAvro.class,
                ((SensorEventAvro) captureSent().value()).getPayload());
        assertEquals(true, switchPayload.getState());

        clearInvocations(kafkaProducer);
        TemperatureSensorEvent temperature = new TemperatureSensorEvent();
        temperature.setId("temp-1");
        temperature.setHubId("hub-1");
        temperature.setTemperatureC(21);
        temperature.setTemperatureF(70);
        service.collectSensorEvent(temperature);
        TemperatureSensorAvro temperaturePayload = assertInstanceOf(TemperatureSensorAvro.class,
                ((SensorEventAvro) captureSent().value()).getPayload());
        assertEquals(21, temperaturePayload.getTemperatureC());
        assertEquals(70, temperaturePayload.getTemperatureF());
    }

    @Test
    void shouldMapDeviceAddedEventAndSendToHubsTopic() {
        DeviceAddedEvent event = new DeviceAddedEvent();
        event.setHubId("hub-1");
        event.setTimestamp(Instant.parse("2026-12-17T14:41:59.513Z"));
        event.setId("motion-1");
        event.setDeviceType(DeviceType.MOTION_SENSOR);

        service.collectHubEvent(event);

        Sent sent = captureSent();
        assertEquals("telemetry.hubs.v1", sent.topic());
        assertEquals(Instant.parse("2026-12-17T14:41:59.513Z").toEpochMilli(), sent.timestamp().longValue());
        assertEquals("hub-1", sent.key());
        HubEventAvro avro = assertInstanceOf(HubEventAvro.class, sent.value());
        assertEquals("hub-1", avro.getHubId());
        assertEquals(Instant.parse("2026-12-17T14:41:59.513Z"), avro.getTimestamp());
        DeviceAddedEventAvro payload = assertInstanceOf(DeviceAddedEventAvro.class, avro.getPayload());
        assertEquals("motion-1", payload.getId());
        assertEquals(DeviceTypeAvro.MOTION_SENSOR, payload.getType());
    }

    @Test
    void shouldMapDeviceRemovedEvent() {
        DeviceRemovedEvent event = new DeviceRemovedEvent();
        event.setHubId("hub-2");
        event.setId("device-1");

        service.collectHubEvent(event);

        Sent sent = captureSent();
        HubEventAvro avro = assertInstanceOf(HubEventAvro.class, sent.value());
        DeviceRemovedEventAvro payload = assertInstanceOf(DeviceRemovedEventAvro.class, avro.getPayload());
        assertEquals("device-1", payload.getId());
    }

    @Test
    void shouldMapScenarioAddedEvent() {
        ScenarioCondition condition1 = new ScenarioCondition();
        condition1.setSensorId("motion-1");
        condition1.setType(ConditionType.MOTION);
        condition1.setOperation(ConditionOperation.EQUALS);
        condition1.setValue(1);

        ScenarioCondition condition2 = new ScenarioCondition();
        condition2.setSensorId("switch-1");
        condition2.setType(ConditionType.SWITCH);
        condition2.setOperation(ConditionOperation.EQUALS);
        condition2.setValue(true);

        ScenarioCondition condition3 = new ScenarioCondition();
        condition3.setSensorId("temp-1");
        condition3.setType(ConditionType.TEMPERATURE);
        condition3.setOperation(ConditionOperation.LOWER_THAN);
        condition3.setValue(null);

        DeviceAction action1 = new DeviceAction();
        action1.setSensorId("lamp-1");
        action1.setType(ActionType.ACTIVATE);
        action1.setValue(null);

        DeviceAction action2 = new DeviceAction();
        action2.setSensorId("dimmer-1");
        action2.setType(ActionType.SET_VALUE);
        action2.setValue(80);

        ScenarioAddedEvent event = new ScenarioAddedEvent();
        event.setHubId("hub-1");
        event.setName("Scenario");
        event.setConditions(List.of(condition1, condition2, condition3));
        event.setActions(List.of(action1, action2));

        service.collectHubEvent(event);

        HubEventAvro avro = assertInstanceOf(HubEventAvro.class, captureSent().value());
        ScenarioAddedEventAvro payload = assertInstanceOf(ScenarioAddedEventAvro.class, avro.getPayload());
        assertEquals("Scenario", payload.getName());
        assertEquals(3, payload.getConditions().size());
        ScenarioConditionAvro c1 = payload.getConditions().get(0);
        assertEquals("motion-1", c1.getSensorId());
        assertEquals(ConditionTypeAvro.MOTION, c1.getType());
        assertEquals(ConditionOperationAvro.EQUALS, c1.getOperation());
        assertEquals(1, c1.getValue());
        assertEquals(true, payload.getConditions().get(1).getValue());
        assertNull(payload.getConditions().get(2).getValue());

        assertEquals(2, payload.getActions().size());
        assertDeviceActions(payload);
    }

    private void assertDeviceActions(ScenarioAddedEventAvro payload) {
        ru.yandex.practicum.kafka.telemetry.event.DeviceActionAvro a1 = payload.getActions().get(0);
        assertEquals("lamp-1", a1.getSensorId());
        assertEquals(ActionTypeAvro.ACTIVATE, a1.getType());
        assertNull(a1.getValue());
        ru.yandex.practicum.kafka.telemetry.event.DeviceActionAvro a2 = payload.getActions().get(1);
        assertEquals("dimmer-1", a2.getSensorId());
        assertEquals(ActionTypeAvro.SET_VALUE, a2.getType());
        assertEquals(80, a2.getValue());
    }

    @Test
    void shouldMapScenarioRemovedEvent() {
        ScenarioRemovedEvent event = new ScenarioRemovedEvent();
        event.setHubId("hub-1");
        event.setName("Scenario");

        service.collectHubEvent(event);

        HubEventAvro avro = assertInstanceOf(HubEventAvro.class, captureSent().value());
        ScenarioRemovedEventAvro payload = assertInstanceOf(ScenarioRemovedEventAvro.class, avro.getPayload());
        assertEquals("Scenario", payload.getName());
    }

    @Test
    void shouldRejectUnsupportedConditionValue() {
        ScenarioCondition condition = new ScenarioCondition();
        condition.setSensorId("sensor-1");
        condition.setType(ConditionType.TEMPERATURE);
        condition.setOperation(ConditionOperation.LOWER_THAN);
        condition.setValue("not-a-number");

        ScenarioAddedEvent event = new ScenarioAddedEvent();
        event.setHubId("hub-1");
        event.setName("Invalid scenario");
        event.setConditions(List.of(condition));
        event.setActions(List.of());

        assertThrows(IllegalArgumentException.class, () -> service.collectHubEvent(event));
        verifyNoInteractions(kafkaProducer);
    }

    @Test
    void shouldHandleAsyncSendCallbackWithoutThrowing() {
        ClimateSensorEvent event = new ClimateSensorEvent();
        event.setId("climate-1");
        event.setHubId("hub-1");
        event.setTemperatureC(21);
        event.setHumidity(45);
        event.setCo2Level(600);

        service.collectSensorEvent(event);
        Sent sent = captureSent();

        assertDoesNotThrow(() -> sent.callback().onCompletion(null, new RuntimeException("broker unavailable")));
    }

    @Test
    void shouldFlushAndCloseProducerOnShutdown() {
        InOrder order = inOrder(kafkaProducer);

        service.shutdown();

        order.verify(kafkaProducer).flush();
        order.verify(kafkaProducer).close();
    }

    private Sent captureSent() {
        ArgumentCaptor<ProducerRecord<String, SpecificRecordBase>> recordCaptor =
                ArgumentCaptor.forClass(ProducerRecord.class);
        ArgumentCaptor<Callback> callbackCaptor = ArgumentCaptor.forClass(Callback.class);
        verify(kafkaProducer).send(recordCaptor.capture(), callbackCaptor.capture());
        ProducerRecord<String, SpecificRecordBase> record = recordCaptor.getValue();
        return new Sent(record.topic(), record.timestamp(), record.key(), record.value(), callbackCaptor.getValue());
    }

    private record Sent(String topic, Long timestamp, String key, SpecificRecordBase value, Callback callback) {
    }
}
