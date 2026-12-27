package ru.yandex.practicum.telemetry.aggregator.service;

import org.springframework.stereotype.Component;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorStateAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

@Component
public class SnapshotStorage {

    private final Map<String, SensorsSnapshotAvro> snapshots = new HashMap<>();

    public synchronized Optional<SensorsSnapshotAvro> updateState(SensorEventAvro event) {
        SensorsSnapshotAvro snapshot = snapshots.get(event.getHubId());
        Map<String, SensorStateAvro> sensorsState = snapshot == null
                ? new HashMap<>()
                : new HashMap<>(snapshot.getSensorsState());

        SensorStateAvro oldState = sensorsState.get(event.getId());
        if (oldState != null
                && (oldState.getTimestamp().isAfter(event.getTimestamp())
                || Objects.equals(oldState.getData(), event.getPayload()))) {
            return Optional.empty();
        }

        SensorStateAvro newState = SensorStateAvro.newBuilder()
                .setTimestamp(event.getTimestamp())
                .setData(event.getPayload())
                .build();
        sensorsState.put(event.getId(), newState);

        SensorsSnapshotAvro updated = SensorsSnapshotAvro.newBuilder()
                .setHubId(event.getHubId())
                .setTimestamp(event.getTimestamp())
                .setSensorsState(sensorsState)
                .build();
        snapshots.put(event.getHubId(), updated);
        return Optional.of(updated);
    }
}
