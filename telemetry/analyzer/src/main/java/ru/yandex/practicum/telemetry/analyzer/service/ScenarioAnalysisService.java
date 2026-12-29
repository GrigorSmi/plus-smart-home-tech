package ru.yandex.practicum.telemetry.analyzer.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionRequest;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.telemetry.analyzer.repository.ScenarioRepository;

import java.util.List;

@Slf4j
@Service
@RequiredArgsConstructor
public class ScenarioAnalysisService {

    private final ScenarioRepository scenarioRepository;
    private final ScenarioEvaluator scenarioEvaluator;
    private final HubRouterClient hubRouterClient;
    private final TransactionTemplate transactionTemplate;

    public void analyze(SensorsSnapshotAvro snapshot) {
        List<DeviceActionRequest> requests = transactionTemplate.execute(status ->
                scenarioRepository.findByHubId(snapshot.getHubId()).stream()
                        .flatMap(scenario -> scenarioEvaluator.evaluate(scenario, snapshot).stream())
                        .toList());
        if (requests == null || requests.isEmpty()) {
            return;
        }
        requests.forEach(hubRouterClient::send);
    }
}
