package ru.yandex.practicum.telemetry.analyzer.kafka;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.test.util.ReflectionTestUtils;
import ru.yandex.practicum.kafka.telemetry.event.HubEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioAddedEventAvro;
import ru.yandex.practicum.telemetry.analyzer.service.ScenarioService;
import ru.yandex.practicum.telemetry.analyzer.service.SensorService;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class HubEventProcessorTest {

    @Test
    void shouldCommitOffsetAfterSuccessfulEventProcessing() {
        @SuppressWarnings("unchecked")
        KafkaConsumer<String, HubEventAvro> consumer = mock(KafkaConsumer.class);
        SensorService sensorService = mock(SensorService.class);
        ScenarioService scenarioService = mock(ScenarioService.class);
        HubEventProcessor processor = new HubEventProcessor(consumer, sensorService, scenarioService);
        ReflectionTestUtils.setField(processor, "topic", "telemetry.hubs.v1");
        ReflectionTestUtils.setField(processor, "pollTimeoutMs", 100L);

        ConsumerRecords<String, HubEventAvro> records = records(42L);

        when(consumer.poll(any(Duration.class)))
                .thenReturn(records)
                .thenThrow(new org.apache.kafka.common.errors.WakeupException());

        processor.run();

        @SuppressWarnings("unchecked")
        ArgumentCaptor<Map<TopicPartition, OffsetAndMetadata>> offsetsCaptor =
                ArgumentCaptor.forClass(Map.class);
        verify(consumer).commitSync(offsetsCaptor.capture());
        Map<TopicPartition, OffsetAndMetadata> committed = offsetsCaptor.getValue();
        TopicPartition partition = new TopicPartition("telemetry.hubs.v1", 0);
        assertEquals(43L, committed.get(partition).offset());
        verify(consumer).close();
    }

    @Test
    void shouldNotCommitOffsetAndShouldCloseConsumerWhenEventProcessingFails() {
        @SuppressWarnings("unchecked")
        KafkaConsumer<String, HubEventAvro> consumer = mock(KafkaConsumer.class);
        SensorService sensorService = mock(SensorService.class);
        ScenarioService scenarioService = mock(ScenarioService.class);
        HubEventProcessor processor = new HubEventProcessor(consumer, sensorService, scenarioService);
        ReflectionTestUtils.setField(processor, "topic", "telemetry.hubs.v1");
        ReflectionTestUtils.setField(processor, "pollTimeoutMs", 100L);

        when(consumer.poll(any(Duration.class))).thenReturn(records(7L));
        doThrow(new IllegalArgumentException("sensor not found"))
                .when(scenarioService).addOrUpdateScenario(any(), any());

        assertThrows(IllegalArgumentException.class, processor::run);

        verify(consumer, never()).commitSync(anyMap());
        verify(consumer).close();
    }

    private ConsumerRecords<String, HubEventAvro> records(long offset) {
        HubEventAvro event = HubEventAvro.newBuilder()
                .setHubId("hub-1")
                .setTimestamp(Instant.parse("2026-12-27T10:00:00Z"))
                .setPayload(ScenarioAddedEventAvro.newBuilder()
                        .setName("scenario-1")
                        .setConditions(List.of())
                        .setActions(List.of())
                        .build())
                .build();
        ConsumerRecord<String, HubEventAvro> record =
                new ConsumerRecord<>("telemetry.hubs.v1", 0, offset, "hub-1", event);
        return new ConsumerRecords<>(Map.of(
                new TopicPartition("telemetry.hubs.v1", 0), List.of(record)));
    }
}
