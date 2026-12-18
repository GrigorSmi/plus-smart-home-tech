package ru.yandex.practicum.telemetry.collector.controller;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.http.MediaType;
import org.springframework.http.converter.json.MappingJackson2HttpMessageConverter;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.validation.beanvalidation.LocalValidatorFactoryBean;
import ru.yandex.practicum.telemetry.collector.model.ActionType;
import ru.yandex.practicum.telemetry.collector.model.ClimateSensorEvent;
import ru.yandex.practicum.telemetry.collector.model.ConditionOperation;
import ru.yandex.practicum.telemetry.collector.model.ConditionType;
import ru.yandex.practicum.telemetry.collector.model.DeviceAddedEvent;
import ru.yandex.practicum.telemetry.collector.model.DeviceRemovedEvent;
import ru.yandex.practicum.telemetry.collector.model.DeviceType;
import ru.yandex.practicum.telemetry.collector.model.HubEvent;
import ru.yandex.practicum.telemetry.collector.model.LightSensorEvent;
import ru.yandex.practicum.telemetry.collector.model.MotionSensorEvent;
import ru.yandex.practicum.telemetry.collector.model.ScenarioAddedEvent;
import ru.yandex.practicum.telemetry.collector.model.ScenarioRemovedEvent;
import ru.yandex.practicum.telemetry.collector.model.SensorEvent;
import ru.yandex.practicum.telemetry.collector.model.SwitchSensorEvent;
import ru.yandex.practicum.telemetry.collector.model.TemperatureSensorEvent;
import ru.yandex.practicum.telemetry.collector.service.CollectorService;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class EventControllerTest {

    private CollectorService collectorService;
    private MockMvc mockMvc;

    @BeforeEach
    void setUp() {
        collectorService = mock(CollectorService.class);
        ObjectMapper objectMapper = JsonMapper.builder()
                .addModule(new JavaTimeModule())
                .build();
        LocalValidatorFactoryBean validator = new LocalValidatorFactoryBean();
        validator.afterPropertiesSet();
        mockMvc = MockMvcBuilders.standaloneSetup(new EventController(collectorService))
                .setValidator(validator)
                .setMessageConverters(new MappingJackson2HttpMessageConverter(objectMapper))
                .build();
    }

    @Test
    void shouldDeserializeAndAcceptLightSensorEvent() throws Exception {
        String json = """
                {
                  "id": "sensor.light.3",
                  "hubId": "hub-2",
                  "timestamp": "2024-08-06T15:11:24.157Z",
                  "linkQuality": 75,
                  "luminosity": 59,
                  "type": "LIGHT_SENSOR_EVENT"
                }
                """;

        mockMvc.perform(post("/events/sensors")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json))
                .andExpect(status().isOk());

        ArgumentCaptor<SensorEvent> captor = ArgumentCaptor.forClass(SensorEvent.class);
        verify(collectorService).collectSensorEvent(captor.capture());
        LightSensorEvent event = assertInstanceOf(LightSensorEvent.class, captor.getValue());
        assertEquals("sensor.light.3", event.getId());
        assertEquals("hub-2", event.getHubId());
        assertEquals(Instant.parse("2024-08-06T15:11:24.157Z"), event.getTimestamp());
        assertEquals(75, event.getLinkQuality());
        assertEquals(59, event.getLuminosity());
    }

    @Test
    void shouldDeserializeAllSensorEventSubtypes() throws Exception {
        assertSensorEvent("""
                {"id":"s1","hubId":"hub-1","timestamp":"2024-08-06T15:11:24.157Z",
                 "temperatureC":21,"humidity":45,"co2Level":600,"type":"CLIMATE_SENSOR_EVENT"}
                """, ClimateSensorEvent.class);
        assertSensorEvent("""
                {"id":"s2","hubId":"hub-1","timestamp":"2024-08-06T15:11:24.157Z",
                 "linkQuality":80,"motion":true,"voltage":12,"type":"MOTION_SENSOR_EVENT"}
                """, MotionSensorEvent.class);
        assertSensorEvent("""
                {"id":"s3","hubId":"hub-1","timestamp":"2024-08-06T15:11:24.157Z",
                 "state":true,"type":"SWITCH_SENSOR_EVENT"}
                """, SwitchSensorEvent.class);
        assertSensorEvent("""
                {"id":"s4","hubId":"hub-1","timestamp":"2024-08-06T15:11:24.157Z",
                 "temperatureC":21,"temperatureF":70,"type":"TEMPERATURE_SENSOR_EVENT"}
                """, TemperatureSensorEvent.class);
    }

    private void assertSensorEvent(String json, Class<? extends SensorEvent> expectedType) throws Exception {
        clearInvocations(collectorService);
        mockMvc.perform(post("/events/sensors")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json))
                .andExpect(status().isOk());
        ArgumentCaptor<SensorEvent> captor = ArgumentCaptor.forClass(SensorEvent.class);
        verify(collectorService).collectSensorEvent(captor.capture());
        assertInstanceOf(expectedType, captor.getValue());
    }

    @Test
    void shouldDeserializeAndAcceptDeviceAddedEvent() throws Exception {
        String json = """
                {
                  "hubId": "hub-1",
                  "timestamp": "2026-12-17T14:41:59.513867900Z",
                  "id": "c7b8d4a1-8e37-4c1d-9130-5b0150e13954",
                  "deviceType": "MOTION_SENSOR",
                  "type": "DEVICE_ADDED"
                }
                """;

        mockMvc.perform(post("/events/hubs")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json))
                .andExpect(status().isOk());

        ArgumentCaptor<HubEvent> captor = ArgumentCaptor.forClass(HubEvent.class);
        verify(collectorService).collectHubEvent(captor.capture());
        DeviceAddedEvent event = assertInstanceOf(DeviceAddedEvent.class, captor.getValue());
        assertEquals("hub-1", event.getHubId());
        assertEquals("c7b8d4a1-8e37-4c1d-9130-5b0150e13954", event.getId());
        assertEquals(DeviceType.MOTION_SENSOR, event.getDeviceType());
    }

    @Test
    void shouldDeserializeAndAcceptDeviceRemovedEvent() throws Exception {
        String json = """
                {"hubId":"hub-1","timestamp":"2026-12-17T14:41:59.513Z",
                 "id":"device-1","type":"DEVICE_REMOVED"}
                """;

        mockMvc.perform(post("/events/hubs")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json))
                .andExpect(status().isOk());

        ArgumentCaptor<HubEvent> captor = ArgumentCaptor.forClass(HubEvent.class);
        verify(collectorService).collectHubEvent(captor.capture());
        DeviceRemovedEvent event = assertInstanceOf(DeviceRemovedEvent.class, captor.getValue());
        assertEquals("device-1", event.getId());
    }

    @Test
    void shouldDeserializeAndAcceptScenarioAddedEvent() throws Exception {
        String json = """
                {
                  "hubId": "hub-1",
                  "timestamp": "2026-12-17T14:41:59.513Z",
                  "name": "Автосвет (коридор)",
                  "type": "SCENARIO_ADDED",
                  "conditions": [
                    {"sensorId": "motion-1", "type": "MOTION", "operation": "EQUALS", "value": 1},
                    {"sensorId": "light-1", "type": "LUMINOSITY", "operation": "LOWER_THAN", "value": 500}
                  ],
                  "actions": [
                    {"sensorId": "lamp-1", "type": "ACTIVATE", "value": null},
                    {"sensorId": "lamp-2", "type": "SET_VALUE", "value": 80}
                  ]
                }
                """;

        mockMvc.perform(post("/events/hubs")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json))
                .andExpect(status().isOk());

        ArgumentCaptor<HubEvent> captor = ArgumentCaptor.forClass(HubEvent.class);
        verify(collectorService).collectHubEvent(captor.capture());
        ScenarioAddedEvent event = assertInstanceOf(ScenarioAddedEvent.class, captor.getValue());
        assertEquals("Автосвет (коридор)", event.getName());
        assertEquals(2, event.getConditions().size());
        assertEquals(ConditionType.MOTION, event.getConditions().get(0).getType());
        assertEquals(ConditionOperation.EQUALS, event.getConditions().get(0).getOperation());
        assertEquals(1, event.getConditions().get(0).getValue());
        assertEquals(2, event.getActions().size());
        assertEquals(ActionType.ACTIVATE, event.getActions().get(0).getType());
        assertNull(event.getActions().get(0).getValue());
        assertEquals(80, event.getActions().get(1).getValue());
    }

    @Test
    void shouldAcceptBooleanConditionValue() throws Exception {
        String json = """
                {
                  "hubId": "hub-1",
                  "timestamp": "2026-12-17T14:41:59.513Z",
                  "name": "Switch scenario",
                  "type": "SCENARIO_ADDED",
                  "conditions": [
                    {"sensorId": "switch-1", "type": "SWITCH", "operation": "EQUALS", "value": true}
                  ],
                  "actions": []
                }
                """;

        mockMvc.perform(post("/events/hubs")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json))
                .andExpect(status().isOk());

        ArgumentCaptor<HubEvent> captor = ArgumentCaptor.forClass(HubEvent.class);
        verify(collectorService).collectHubEvent(captor.capture());
        ScenarioAddedEvent event = assertInstanceOf(ScenarioAddedEvent.class, captor.getValue());
        assertEquals(true, event.getConditions().get(0).getValue());
    }

    @Test
    void shouldRejectUnsupportedConditionValue() throws Exception {
        String json = """
                {
                  "hubId": "hub-1",
                  "timestamp": "2026-12-17T14:41:59.513Z",
                  "name": "Invalid scenario",
                  "type": "SCENARIO_ADDED",
                  "conditions": [
                    {"sensorId": "temp-1", "type": "TEMPERATURE", "operation": "LOWER_THAN", "value": "abc"}
                  ],
                  "actions": []
                }
                """;

        mockMvc.perform(post("/events/hubs")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json))
                .andExpect(status().isBadRequest());

        verifyNoInteractions(collectorService);
    }

    @Test
    void shouldDeserializeAndAcceptScenarioRemovedEvent() throws Exception {
        String json = """
                {"hubId":"hub-1","timestamp":"2026-12-17T14:41:59.513Z",
                 "name":"Выключить весь свет","type":"SCENARIO_REMOVED"}
                """;

        mockMvc.perform(post("/events/hubs")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json))
                .andExpect(status().isOk());

        ArgumentCaptor<HubEvent> captor = ArgumentCaptor.forClass(HubEvent.class);
        verify(collectorService).collectHubEvent(captor.capture());
        ScenarioRemovedEvent event = assertInstanceOf(ScenarioRemovedEvent.class, captor.getValue());
        assertEquals("Выключить весь свет", event.getName());
    }
}
