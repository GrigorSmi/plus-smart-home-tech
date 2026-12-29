package ru.yandex.practicum.telemetry.analyzer.service;

import org.junit.jupiter.api.Test;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.TransactionCallback;
import org.springframework.transaction.support.TransactionTemplate;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionRequest;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.telemetry.analyzer.model.Scenario;
import ru.yandex.practicum.telemetry.analyzer.repository.ScenarioRepository;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ScenarioAnalysisServiceTest {

    @Test
    void shouldSendActionsOnlyAfterTransactionIsFinished() {
        ScenarioRepository scenarioRepository = mock(ScenarioRepository.class);
        ScenarioEvaluator scenarioEvaluator = mock(ScenarioEvaluator.class);
        HubRouterClient hubRouterClient = mock(HubRouterClient.class);
        TransactionTemplate transactionTemplate = mock(TransactionTemplate.class);

        SensorsSnapshotAvro snapshot = SensorsSnapshotAvro.newBuilder()
                .setHubId("hub-1")
                .setTimestamp(Instant.parse("2026-12-27T10:00:00Z"))
                .setSensorsState(Map.of())
                .build();
        Scenario scenario = new Scenario("hub-1", "scenario-1");
        DeviceActionRequest request = DeviceActionRequest.newBuilder()
                .setHubId("hub-1")
                .setScenarioName("scenario-1")
                .build();

        when(scenarioRepository.findByHubId("hub-1")).thenReturn(List.of(scenario));
        when(scenarioEvaluator.evaluate(scenario, snapshot)).thenReturn(List.of(request));

        AtomicBoolean transactionFinished = new AtomicBoolean(false);
        when(transactionTemplate.execute(any())).thenAnswer(invocation -> {
            TransactionCallback<?> callback = invocation.getArgument(0);
            Object result = callback.doInTransaction(mock(TransactionStatus.class));
            transactionFinished.set(true);
            return result;
        });
        doAnswer(invocation -> {
            assertTrue(transactionFinished.get(), "Hub Router must be called after transaction completion");
            return null;
        }).when(hubRouterClient).send(any());

        ScenarioAnalysisService service = new ScenarioAnalysisService(
                scenarioRepository, scenarioEvaluator, hubRouterClient, transactionTemplate);

        service.analyze(snapshot);

        verify(scenarioEvaluator).evaluate(scenario, snapshot);
        verify(hubRouterClient).send(request);
        verify(transactionTemplate).execute(any());
    }
}
