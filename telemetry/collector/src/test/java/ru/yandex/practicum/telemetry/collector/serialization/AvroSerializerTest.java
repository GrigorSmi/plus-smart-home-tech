package ru.yandex.practicum.telemetry.collector.serialization;

import org.apache.avro.io.DecoderFactory;
import org.apache.avro.specific.SpecificDatumReader;
import org.junit.jupiter.api.Test;
import ru.yandex.practicum.kafka.telemetry.event.ClimateSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

class AvroSerializerTest {

    @Test
    void shouldSerializeRecordToRawAvroBinary() throws Exception {
        ClimateSensorAvro payload = ClimateSensorAvro.newBuilder()
                .setTemperatureC(21)
                .setHumidity(45)
                .setCo2Level(600)
                .build();
        SensorEventAvro original = SensorEventAvro.newBuilder()
                .setId("climate-1")
                .setHubId("hub-1")
                .setTimestamp(Instant.parse("2024-08-06T15:11:24.157Z"))
                .setPayload(payload)
                .build();

        byte[] bytes = new AvroSerializer().serialize("telemetry.sensors.v1", original);

        SpecificDatumReader<SensorEventAvro> reader =
                new SpecificDatumReader<>(SensorEventAvro.getClassSchema());
        SensorEventAvro decoded = reader.read(null, DecoderFactory.get().binaryDecoder(bytes, null));

        assertEquals(original.getId(), decoded.getId());
        assertEquals(original.getHubId(), decoded.getHubId());
        assertEquals(original.getTimestamp(), decoded.getTimestamp());
        ClimateSensorAvro decodedPayload = assertInstanceOf(ClimateSensorAvro.class, decoded.getPayload());
        assertEquals(21, decodedPayload.getTemperatureC());
        assertEquals(45, decodedPayload.getHumidity());
        assertEquals(600, decodedPayload.getCo2Level());
    }
}
