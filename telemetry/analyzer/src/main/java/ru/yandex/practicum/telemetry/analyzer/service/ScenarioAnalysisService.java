package ru.yandex.practicum.telemetry.analyzer.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import ru.yandex.practicum.kafka.telemetry.event.SensorsSnapshotAvro;
import ru.yandex.practicum.telemetry.analyzer.repository.ScenarioRepository;

@Slf4j
@Service
@RequiredArgsConstructor
public class ScenarioAnalysisService {

    private final ScenarioRepository scenarioRepository;
    private final ScenarioEvaluator scenarioEvaluator;
    private final HubRouterClient hubRouterClient;

    @Transactional(readOnly = true)
    public void analyze(SensorsSnapshotAvro snapshot) {
        scenarioRepository.findByHubId(snapshot.getHubId()).forEach(scenario ->
                scenarioEvaluator.evaluate(scenario, snapshot)
                        .forEach(hubRouterClient::send));
    }
}
