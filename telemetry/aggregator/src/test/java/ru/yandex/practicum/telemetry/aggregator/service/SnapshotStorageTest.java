package ru.yandex.practicum.telemetry.aggregator.service;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import ru.yandex.practicum.kafka.telemetry.event.LightSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.MotionSensorAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorStateAvro;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.kafka.telemetry.event.SwitchSensorAvro;

import java.time.Instant;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SnapshotStorageTest {

    private static final Instant T1 = Instant.parse("2026-12-27T10:00:00Z");
    private static final Instant T2 = Instant.parse("2026-12-27T10:00:01Z");
    private static final Instant T3 = Instant.parse("2026-12-27T10:00:02Z");

    private SnapshotStorage storage;

    @BeforeEach
    void setUp() {
        storage = new SnapshotStorage();
    }

    @Test
    void shouldCreateSnapshotForFirstEvent() {
        MotionSensorAvro motion = motion(true);

        Optional<SensorsSnapshotAvro> result = storage.updateState(event("hub-1", "motion-1", T1, motion));

        assertTrue(result.isPresent());
        SensorsSnapshotAvro snapshot = result.get();
        assertEquals("hub-1", snapshot.getHubId());
        assertEquals(T1, snapshot.getTimestamp());
        assertEquals(1, snapshot.getSensorsState().size());
        SensorStateAvro state = snapshot.getSensorsState().get("motion-1");
        assertEquals(T1, state.getTimestamp());
        assertEquals(motion, state.getData());
    }

    @Test
    void shouldAddSecondSensorAndKeepExistingState() {
        MotionSensorAvro motion = motion(true);
        LightSensorAvro light = LightSensorAvro.newBuilder()
                .setLinkQuality(75)
                .setLuminosity(59)
                .build();
        storage.updateState(event("hub-1", "motion-1", T1, motion));

        Optional<SensorsSnapshotAvro> result = storage.updateState(event("hub-1", "light-1", T2, light));

        assertTrue(result.isPresent());
        SensorsSnapshotAvro snapshot = result.get();
        assertEquals(T2, snapshot.getTimestamp());
        assertEquals(2, snapshot.getSensorsState().size());
        assertEquals(motion, snapshot.getSensorsState().get("motion-1").getData());
        assertEquals(light, snapshot.getSensorsState().get("light-1").getData());
    }

    @Test
    void shouldIgnoreEventWithOlderTimestamp() {
        storage.updateState(event("hub-1", "motion-1", T2, motion(true)));

        Optional<SensorsSnapshotAvro> result = storage.updateState(event("hub-1", "motion-1", T1, motion(false)));

        assertTrue(result.isEmpty());
    }

    @Test
    void shouldIgnoreEventWithSameData() {
        MotionSensorAvro motion = motion(true);
        storage.updateState(event("hub-1", "motion-1", T1, motion));

        Optional<SensorsSnapshotAvro> result = storage.updateState(event("hub-1", "motion-1", T2, motion));

        assertTrue(result.isEmpty());
    }

    @Test
    void shouldUpdateStateWhenDataChangedAndTimestampIsNewer() {
        storage.updateState(event("hub-1", "motion-1", T1, motion(true)));
        MotionSensorAvro changedMotion = motion(false);

        Optional<SensorsSnapshotAvro> result = storage.updateState(event("hub-1", "motion-1", T2, changedMotion));

        assertTrue(result.isPresent());
        SensorsSnapshotAvro snapshot = result.get();
        assertEquals(T2, snapshot.getTimestamp());
        SensorStateAvro state = snapshot.getSensorsState().get("motion-1");
        assertEquals(T2, state.getTimestamp());
        assertEquals(changedMotion, state.getData());
        assertInstanceOf(MotionSensorAvro.class, state.getData());
    }

    @Test
    void shouldKeepSeparateSnapshotsForDifferentHubs() {
        SwitchSensorAvro switchOn = SwitchSensorAvro.newBuilder().setState(true).build();
        SwitchSensorAvro switchOff = SwitchSensorAvro.newBuilder().setState(false).build();

        storage.updateState(event("hub-1", "switch-1", T1, switchOn));
        Optional<SensorsSnapshotAvro> hub2 = storage.updateState(event("hub-2", "switch-1", T3, switchOff));

        assertTrue(hub2.isPresent());
        assertEquals("hub-2", hub2.get().getHubId());
        assertEquals(switchOff, hub2.get().getSensorsState().get("switch-1").getData());
    }

    private MotionSensorAvro motion(boolean motion) {
        return MotionSensorAvro.newBuilder()
                .setLinkQuality(80)
                .setMotion(motion)
                .setVoltage(220)
                .build();
    }

    private SensorEventAvro event(String hubId, String sensorId, Instant timestamp, Object payload) {
        return SensorEventAvro.newBuilder()
                .setId(sensorId)
                .setHubId(hubId)
                .setTimestamp(timestamp)
                .setPayload(payload)
                .build();
    }
}
