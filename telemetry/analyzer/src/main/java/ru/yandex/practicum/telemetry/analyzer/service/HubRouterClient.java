package ru.yandex.practicum.telemetry.analyzer.service;

import io.grpc.StatusRuntimeException;
import lombok.extern.slf4j.Slf4j;
import net.devh.boot.grpc.client.inject.GrpcClient;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionRequest;
import ru.yandex.practicum.grpc.telemetry.hubrouter.HubRouterControllerGrpc;

import java.util.concurrent.TimeUnit;

@Slf4j
@Service
public class HubRouterClient {

    private final HubRouterControllerGrpc.HubRouterControllerBlockingStub hubRouterClient;
    private final long deadlineMs;

    public HubRouterClient(@GrpcClient("hub-router")
                           HubRouterControllerGrpc.HubRouterControllerBlockingStub hubRouterClient,
                           @Value("${analyzer.hub-router.deadline-ms:5000}") long deadlineMs) {
        this.hubRouterClient = hubRouterClient;
        this.deadlineMs = deadlineMs;
    }

    public void send(DeviceActionRequest request) {
        try {
            hubRouterClient.withDeadlineAfter(deadlineMs, TimeUnit.MILLISECONDS)
                    .handleDeviceAction(request);
            log.info("Отправлено действие для хаба {} по сценарию {}: датчик {}, тип {}",
                    request.getHubId(),
                    request.getScenarioName(),
                    request.getAction().getSensorId(),
                    request.getAction().getType());
        } catch (StatusRuntimeException e) {
            log.error("Не удалось отправить команду устройству {} для хаба {} по сценарию {}",
                    request.getAction().getSensorId(),
                    request.getHubId(),
                    request.getScenarioName(),
                    e);
            throw e;
        }
    }
}
