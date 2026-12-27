package ru.yandex.practicum.telemetry.aggregator.serialization;

import org.apache.kafka.common.errors.SerializationException;
import org.junit.jupiter.api.Test;
import ru.yandex.practicum.kafka.telemetry.event.MotionSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

class SensorEventDeserializerTest {

    private final AvroSerializer serializer = new AvroSerializer();
    private final SensorEventDeserializer deserializer = new SensorEventDeserializer();

    @Test
    void shouldDeserializeSerializedSensorEvent() {
        SensorEventAvro event = SensorEventAvro.newBuilder()
                .setId("motion-1")
                .setHubId("hub-1")
                .setTimestamp(Instant.parse("2026-12-27T10:00:00.123Z"))
                .setPayload(MotionSensorAvro.newBuilder()
                        .setLinkQuality(80)
                        .setMotion(true)
                        .setVoltage(220)
                        .build())
                .build();

        byte[] data = serializer.serialize("telemetry.sensors.v1", event);

        SensorEventAvro result = deserializer.deserialize("telemetry.sensors.v1", data);
        assertEquals(event, result);
    }

    @Test
    void shouldReturnNullForNullData() {
        assertNull(deserializer.deserialize("telemetry.sensors.v1", null));
    }

    @Test
    void shouldThrowSerializationExceptionForInvalidData() {
        assertThrows(SerializationException.class,
                () -> deserializer.deserialize("telemetry.sensors.v1", new byte[]{1, 2, 3}));
    }
}
