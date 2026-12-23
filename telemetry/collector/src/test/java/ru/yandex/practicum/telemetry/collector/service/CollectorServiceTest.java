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
import ru.yandex.practicum.kafka.telemetry.event.ClimateSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioRemovedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.verify;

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
    void shouldSendSensorEventToSensorsTopicWithHubKeyAndEventTimestamp() {
        Instant timestamp = Instant.parse("2024-08-06T15:11:24.157Z");
        SensorEventAvro avro = SensorEventAvro.newBuilder()
                .setId("climate-1")
                .setHubId("hub-1")
                .setTimestamp(timestamp)
                .setPayload(ClimateSensorAvro.newBuilder()
                        .setTemperatureC(21)
                        .setHumidity(45)
                        .setCo2Level(600)
                        .build())
                .build();

        service.collectSensorEvent(avro);

        Sent sent = captureSent();
        assertEquals("telemetry.sensors.v1", sent.topic());
        assertEquals(timestamp.toEpochMilli(), sent.timestamp().longValue());
        assertEquals("hub-1", sent.key());
        assertEquals(avro, sent.value());
    }

    @Test
    void shouldSendHubEventToHubsTopicWithHubKeyAndEventTimestamp() {
        Instant timestamp = Instant.parse("2026-12-17T14:41:59.513Z");
        HubEventAvro avro = HubEventAvro.newBuilder()
                .setHubId("hub-1")
                .setTimestamp(timestamp)
                .setPayload(ScenarioRemovedEventAvro.newBuilder()
                        .setName("Scenario")
                        .build())
                .build();

        service.collectHubEvent(avro);

        Sent sent = captureSent();
        assertEquals("telemetry.hubs.v1", sent.topic());
        assertEquals(timestamp.toEpochMilli(), sent.timestamp().longValue());
        assertEquals("hub-1", sent.key());
        assertEquals(avro, sent.value());
    }

    @Test
    void shouldHandleAsyncSendCallbackWithoutThrowing() {
        SensorEventAvro avro = SensorEventAvro.newBuilder()
                .setId("climate-1")
                .setHubId("hub-1")
                .setTimestamp(Instant.now())
                .setPayload(ClimateSensorAvro.newBuilder()
                        .setTemperatureC(21)
                        .setHumidity(45)
                        .setCo2Level(600)
                        .build())
                .build();
        service.collectSensorEvent(avro);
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

    @SuppressWarnings("unchecked")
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
