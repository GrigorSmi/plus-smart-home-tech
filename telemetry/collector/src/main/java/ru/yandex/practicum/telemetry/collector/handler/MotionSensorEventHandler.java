package ru.yandex.practicum.telemetry.collector.handler;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.telemetry.event.MotionSensorAvro;
import ru.yandex.practicum.telemetry.collector.service.CollectorService;
import ru.yandex.practicum.telemetry.collector.service.EventProtoMapper;
import ru.yandex.practicum.grpc.telemetry.event.MotionSensorProto;
import ru.yandex.practicum.grpc.telemetry.event.SensorEventProto;

@Component
@RequiredArgsConstructor
public class MotionSensorEventHandler implements SensorEventHandler {

    private final CollectorService collectorService;

    @Override
    public SensorEventProto.PayloadCase getMessageType() {
        return SensorEventProto.PayloadCase.MOTION_SENSOR;
    }

    @Override
    public void handle(SensorEventProto event) {
        MotionSensorProto sensor = event.getMotionSensor();
        MotionSensorAvro payload = MotionSensorAvro.newBuilder()
                .setLinkQuality(sensor.getLinkQuality())
                .setMotion(sensor.getMotion())
                .setVoltage(sensor.getVoltage())
                .build();
        collectorService.collectSensorEvent(EventProtoMapper.toSensorEventAvro(event, payload));
    }
}
