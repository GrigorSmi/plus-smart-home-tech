package ru.yandex.practicum.telemetry.collector.handler;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.telemetry.event.LightSensorAvro;
import ru.yandex.practicum.telemetry.collector.service.CollectorService;
import ru.yandex.practicum.telemetry.collector.service.EventProtoMapper;
import ru.yandex.practicum.grpc.telemetry.event.LightSensorProto;
import ru.yandex.practicum.grpc.telemetry.event.SensorEventProto;

@Component
@RequiredArgsConstructor
public class LightSensorEventHandler implements SensorEventHandler {

    private final CollectorService collectorService;

    @Override
    public SensorEventProto.PayloadCase getMessageType() {
        return SensorEventProto.PayloadCase.LIGHT_SENSOR;
    }

    @Override
    public void handle(SensorEventProto event) {
        LightSensorProto sensor = event.getLightSensor();
        LightSensorAvro payload = LightSensorAvro.newBuilder()
                .setLinkQuality(sensor.getLinkQuality())
                .setLuminosity(sensor.getLuminosity())
                .build();
        collectorService.collectSensorEvent(EventProtoMapper.toSensorEventAvro(event, payload));
    }
}
