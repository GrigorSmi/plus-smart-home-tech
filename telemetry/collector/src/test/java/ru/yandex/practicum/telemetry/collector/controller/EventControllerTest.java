package ru.yandex.practicum.telemetry.collector.controller;

import com.google.protobuf.Empty;
import com.google.protobuf.Timestamp;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import ru.yandex.practicum.grpc.telemetry.event.HubEventProto;
import ru.yandex.practicum.grpc.telemetry.event.SensorEventProto;
import ru.yandex.practicum.grpc.telemetry.event.SwitchSensorProto;
import ru.yandex.practicum.telemetry.collector.handler.HubEventHandler;
import ru.yandex.practicum.telemetry.collector.handler.SensorEventHandler;

import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

class EventControllerTest {

    @Test
    void shouldDispatchSensorEventToMatchingHandlerAndComplete() {
        SensorEventHandler handler = mock(SensorEventHandler.class);
        org.mockito.Mockito.when(handler.getMessageType())
                .thenReturn(SensorEventProto.PayloadCase.SWITCH_SENSOR);
        HubEventHandler hubHandler = mock(HubEventHandler.class);
        org.mockito.Mockito.when(hubHandler.getMessageType())
                .thenReturn(HubEventProto.PayloadCase.SCENARIO_REMOVED);
        EventController controller = new EventController(Set.of(handler), Set.of(hubHandler));

        SensorEventProto request = SensorEventProto.newBuilder()
                .setId("switch-1")
                .setHubId("hub-1")
                .setTimestamp(Timestamp.newBuilder().setSeconds(1700000000L).setNanos(123000000))
                .setSwitchSensor(SwitchSensorProto.newBuilder().setState(true))
                .build();
        StreamObserver<Empty> responseObserver = mock(StreamObserver.class);

        controller.collectSensorEvent(request, responseObserver);

        verify(handler).handle(request);
        verify(responseObserver).onNext(Empty.getDefaultInstance());
        verify(responseObserver).onCompleted();
    }

    @Test
    void shouldDispatchHubEventToMatchingHandlerAndComplete() {
        SensorEventHandler sensorHandler = mock(SensorEventHandler.class);
        org.mockito.Mockito.when(sensorHandler.getMessageType())
                .thenReturn(SensorEventProto.PayloadCase.SWITCH_SENSOR);
        HubEventHandler hubHandler = mock(HubEventHandler.class);
        org.mockito.Mockito.when(hubHandler.getMessageType())
                .thenReturn(HubEventProto.PayloadCase.SCENARIO_REMOVED);
        EventController controller = new EventController(Set.of(sensorHandler), Set.of(hubHandler));

        HubEventProto request = HubEventProto.newBuilder()
                .setHubId("hub-1")
                .setTimestamp(Timestamp.newBuilder().setSeconds(1700000000L))
                .setScenarioRemoved(ru.yandex.practicum.grpc.telemetry.event.ScenarioRemovedEventProto
                        .newBuilder().setName("Scenario"))
                .build();
        StreamObserver<Empty> responseObserver = mock(StreamObserver.class);

        controller.collectHubEvent(request, responseObserver);

        verify(hubHandler).handle(request);
        verify(responseObserver).onNext(Empty.getDefaultInstance());
        verify(responseObserver).onCompleted();
    }

    @Test
    void shouldReturnGrpcErrorWhenNoHandlerFound() {
        SensorEventHandler handler = mock(SensorEventHandler.class);
        org.mockito.Mockito.when(handler.getMessageType())
                .thenReturn(SensorEventProto.PayloadCase.SWITCH_SENSOR);
        HubEventHandler hubHandler = mock(HubEventHandler.class);
        org.mockito.Mockito.when(hubHandler.getMessageType())
                .thenReturn(HubEventProto.PayloadCase.SCENARIO_REMOVED);
        EventController controller = new EventController(Set.of(handler), Set.of(hubHandler));

        SensorEventProto request = SensorEventProto.newBuilder()
                .setId("sensor-1")
                .setHubId("hub-1")
                .build();
        StreamObserver<Empty> responseObserver = mock(StreamObserver.class);

        controller.collectSensorEvent(request, responseObserver);

        ArgumentCaptor<Throwable> errorCaptor = ArgumentCaptor.forClass(Throwable.class);
        verify(responseObserver).onError(errorCaptor.capture());
        assertInstanceOf(StatusRuntimeException.class, errorCaptor.getValue());
        verify(handler, never()).handle(any());
    }
}
