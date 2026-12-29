package ru.yandex.practicum.telemetry.analyzer.service;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.Test;
import ru.yandex.practicum.grpc.telemetry.event.DeviceActionRequest;
import ru.yandex.practicum.grpc.telemetry.hubrouter.HubRouterControllerGrpc;

import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class HubRouterClientTest {

    @Test
    void shouldApplyDeadlineAndPropagateGrpcError() {
        HubRouterControllerGrpc.HubRouterControllerBlockingStub stub =
                mock(HubRouterControllerGrpc.HubRouterControllerBlockingStub.class);
        HubRouterControllerGrpc.HubRouterControllerBlockingStub deadlineStub =
                mock(HubRouterControllerGrpc.HubRouterControllerBlockingStub.class);
        when(stub.withDeadlineAfter(5000, TimeUnit.MILLISECONDS)).thenReturn(deadlineStub);
        when(deadlineStub.handleDeviceAction(any()))
                .thenThrow(Status.UNAVAILABLE.asRuntimeException());

        HubRouterClient client = new HubRouterClient(stub, 5000);
        DeviceActionRequest request = DeviceActionRequest.newBuilder()
                .setHubId("hub-1")
                .setScenarioName("scenario-1")
                .build();

        assertThrows(StatusRuntimeException.class, () -> client.send(request));

        verify(stub).withDeadlineAfter(5000, TimeUnit.MILLISECONDS);
        verify(deadlineStub).handleDeviceAction(request);
    }
}
