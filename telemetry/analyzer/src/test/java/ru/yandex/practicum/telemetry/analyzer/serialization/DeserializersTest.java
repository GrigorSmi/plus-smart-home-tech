package ru.yandex.practicum.telemetry.analyzer.serialization;

import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.EncoderFactory;
import org.apache.avro.specific.SpecificDatumWriter;
import org.apache.avro.specific.SpecificRecordBase;
import org.apache.kafka.common.errors.SerializationException;
import org.junit.jupiter.api.Test;
import ru.yandex.practicum.kafka.telemetry.event.ClimateSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorStateAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.time.Instant;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

class DeserializersTest {

    private static final Instant NOW = Instant.parse("2026-12-27T10:00:00Z");

    private final HubEventDeserializer hubEventDeserializer = new HubEventDeserializer();
    private final SensorsSnapshotDeserializer snapshotDeserializer = new SensorsSnapshotDeserializer();

    @Test
    void shouldDeserializeHubEvent() throws IOException {
        HubEventAvro event = HubEventAvro.newBuilder()
                .setHubId("hub-1")
                .setTimestamp(NOW)
                .setPayload(DeviceAddedEventAvro.newBuilder()
                        .setId("sensor-1")
                        .setType(DeviceTypeAvro.TEMPERATURE_SENSOR)
                        .build())
                .build();

        HubEventAvro result = hubEventDeserializer.deserialize("telemetry.hubs.v1", serialize(event));

        assertEquals(event, result);
    }

    @Test
    void shouldDeserializeSnapshot() throws IOException {
        SensorsSnapshotAvro snapshot = SensorsSnapshotAvro.newBuilder()
                .setHubId("hub-1")
                .setTimestamp(NOW)
                .setSensorsState(Map.of("sensor-1", SensorStateAvro.newBuilder()
                        .setTimestamp(NOW)
                        .setData(ClimateSensorAvro.newBuilder()
                                .setTemperatureC(22)
                                .setHumidity(45)
                                .setCo2Level(600)
                                .build())
                        .build()))
                .build();

        SensorsSnapshotAvro result = snapshotDeserializer.deserialize("telemetry.snapshots.v1", serialize(snapshot));

        assertEquals(snapshot, result);
    }

    @Test
    void shouldReturnNullForNullData() {
        assertNull(hubEventDeserializer.deserialize("telemetry.hubs.v1", null));
        assertNull(snapshotDeserializer.deserialize("telemetry.snapshots.v1", null));
    }

    @Test
    void shouldThrowSerializationExceptionForInvalidData() {
        assertThrows(SerializationException.class,
                () -> hubEventDeserializer.deserialize("telemetry.hubs.v1", new byte[]{1, 2, 3}));
        assertThrows(SerializationException.class,
                () -> snapshotDeserializer.deserialize("telemetry.snapshots.v1", new byte[]{1, 2, 3}));
    }

    private byte[] serialize(SpecificRecordBase record) throws IOException {
        try (ByteArrayOutputStream out = new ByteArrayOutputStream()) {
            BinaryEncoder encoder = EncoderFactory.get().binaryEncoder(out, null);
            new SpecificDatumWriter<SpecificRecordBase>(record.getSchema()).write(record, encoder);
            encoder.flush();
            return out.toByteArray();
        }
    }
}
