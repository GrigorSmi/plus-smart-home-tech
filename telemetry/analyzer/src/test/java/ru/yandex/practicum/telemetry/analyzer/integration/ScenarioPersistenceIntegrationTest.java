package ru.yandex.practicum.telemetry.analyzer.integration;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.jdbc.core.JdbcTemplate;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import ru.yandex.practicum.kafka.telemetry.event.ActionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionOperationAvro;
import ru.yandex.practicum.kafka.telemetry.event.ConditionTypeAvro;
import ru.yandex.practicum.kafka.telemetry.event.DeviceActionAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioAddedEventAvro;
import ru.yandex.practicum.kafka.telemetry.event.ScenarioConditionAvro;
import ru.yandex.practicum.telemetry.analyzer.repository.SensorRepository;
import ru.yandex.practicum.telemetry.analyzer.service.ScenarioService;
import ru.yandex.practicum.telemetry.analyzer.service.SensorService;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@SpringBootTest
@Testcontainers(disabledWithoutDocker = true)
class ScenarioPersistenceIntegrationTest {

    @Container
    @ServiceConnection
    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:16");

    @Autowired
    private ScenarioService scenarioService;

    @Autowired
    private SensorService sensorService;

    @Autowired
    private SensorRepository sensorRepository;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @BeforeEach
    void cleanDatabase() {
        jdbcTemplate.execute("""
                TRUNCATE TABLE scenario_conditions, scenario_actions, conditions, actions, scenarios, sensors
                RESTART IDENTITY CASCADE
                """);
    }

    @Test
    void shouldReplaceScenarioConditionsAndActionsOnRepeatedAdd() {
        sensorService.addSensor("hub-1", "sensor-1");
        sensorService.addSensor("hub-1", "sensor-2");

        scenarioService.addOrUpdateScenario("hub-1", scenario("scenario-1",
                List.of(condition("sensor-1", ConditionTypeAvro.TEMPERATURE,
                        ConditionOperationAvro.LOWER_THAN, 15)),
                List.of(action("sensor-2", ActionTypeAvro.ACTIVATE, null))));

        scenarioService.addOrUpdateScenario("hub-1", scenario("scenario-1",
                List.of(condition("sensor-1", ConditionTypeAvro.HUMIDITY,
                        ConditionOperationAvro.GREATER_THAN, 40)),
                List.of(action("sensor-1", ActionTypeAvro.SET_VALUE, 10))));

        assertEquals(1, count("scenarios"));
        assertEquals(1, count("scenario_conditions"));
        assertEquals(1, count("scenario_actions"));
        assertEquals(1, count("conditions"));
        assertEquals(1, count("actions"));
        assertEquals("HUMIDITY", jdbcTemplate.queryForObject(
                "SELECT type FROM conditions", String.class));
        assertEquals(40, jdbcTemplate.queryForObject(
                "SELECT value FROM conditions", Integer.class));
        assertEquals("SET_VALUE", jdbcTemplate.queryForObject(
                "SELECT type FROM actions", String.class));
        assertEquals(10, jdbcTemplate.queryForObject(
                "SELECT value FROM actions", Integer.class));
        assertEquals("sensor-1", jdbcTemplate.queryForObject(
                "SELECT sensor_id FROM scenario_conditions", String.class));
        assertEquals("sensor-1", jdbcTemplate.queryForObject(
                "SELECT sensor_id FROM scenario_actions", String.class));
    }

    @Test
    void shouldRemoveSensorWithScenarioRelations() {
        sensorService.addSensor("hub-1", "sensor-1");
        sensorService.addSensor("hub-1", "sensor-2");

        scenarioService.addOrUpdateScenario("hub-1", scenario("scenario-1",
                List.of(condition("sensor-1", ConditionTypeAvro.TEMPERATURE,
                        ConditionOperationAvro.LOWER_THAN, 15)),
                List.of(action("sensor-2", ActionTypeAvro.ACTIVATE, null),
                        action("sensor-1", ActionTypeAvro.SET_VALUE, 10))));

        sensorService.removeSensor("sensor-1");

        assertTrue(sensorRepository.findById("sensor-1").isEmpty());
        assertTrue(sensorRepository.findById("sensor-2").isPresent());
        assertEquals(0, queryCount(
                "SELECT COUNT(*) FROM scenario_conditions WHERE sensor_id = 'sensor-1'"));
        assertEquals(0, queryCount(
                "SELECT COUNT(*) FROM scenario_actions WHERE sensor_id = 'sensor-1'"));
        assertEquals(1, count("scenario_actions"));
        assertEquals(1, count("scenarios"));
        assertEquals("sensor-2", jdbcTemplate.queryForObject(
                "SELECT sensor_id FROM scenario_actions", String.class));
    }

    private int count(String table) {
        return queryCount("SELECT COUNT(*) FROM " + table);
    }

    private int queryCount(String sql) {
        Integer count = jdbcTemplate.queryForObject(sql, Integer.class);
        return count == null ? 0 : count;
    }

    private ScenarioAddedEventAvro scenario(String name,
                                            List<ScenarioConditionAvro> conditions,
                                            List<DeviceActionAvro> actions) {
        return ScenarioAddedEventAvro.newBuilder()
                .setName(name)
                .setConditions(conditions)
                .setActions(actions)
                .build();
    }

    private ScenarioConditionAvro condition(String sensorId, ConditionTypeAvro type,
                                            ConditionOperationAvro operation, Object value) {
        return ScenarioConditionAvro.newBuilder()
                .setSensorId(sensorId)
                .setType(type)
                .setOperation(operation)
                .setValue(value)
                .build();
    }

    private DeviceActionAvro action(String sensorId, ActionTypeAvro type, Integer value) {
        DeviceActionAvro.Builder builder = DeviceActionAvro.newBuilder()
                .setSensorId(sensorId)
                .setType(type);
        if (value != null) {
            builder.setValue(value);
        }
        return builder.build();
    }
}
