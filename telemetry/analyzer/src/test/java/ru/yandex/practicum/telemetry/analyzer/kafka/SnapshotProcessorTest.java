package ru.yandex.practicum.telemetry.analyzer.kafka;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.telemetry.analyzer.service.ScenarioAnalysisService;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class SnapshotProcessorTest {

    @Test
    void shouldNotCommitOffsetAndShouldCloseConsumerWhenAnalysisFails() {
        @SuppressWarnings("unchecked")
        KafkaConsumer<String, SensorsSnapshotAvro> consumer = mock(KafkaConsumer.class);
        ScenarioAnalysisService analysisService = mock(ScenarioAnalysisService.class);
        SnapshotProcessor processor = new SnapshotProcessor(consumer, analysisService);
        ReflectionTestUtils.setField(processor, "topic", "telemetry.snapshots.v1");
        ReflectionTestUtils.setField(processor, "pollTimeoutMs", 100L);

        SensorsSnapshotAvro snapshot = SensorsSnapshotAvro.newBuilder()
                .setHubId("hub-1")
                .setTimestamp(Instant.parse("2026-12-27T10:00:00Z"))
                .setSensorsState(Map.of())
                .build();
        TopicPartition partition = new TopicPartition("telemetry.snapshots.v1", 0);
        ConsumerRecord<String, SensorsSnapshotAvro> record =
                new ConsumerRecord<>("telemetry.snapshots.v1", 0, 5L, "hub-1", snapshot);
        ConsumerRecords<String, SensorsSnapshotAvro> records =
                new ConsumerRecords<>(Map.of(partition, List.of(record)));

        when(consumer.poll(any(Duration.class))).thenReturn(records);
        doThrow(new IllegalStateException("analysis failed")).when(analysisService).analyze(snapshot);

        assertThrows(IllegalStateException.class, processor::run);

        verify(consumer, never()).commitSync(anyMap());
        verify(consumer).close();
    }
}
