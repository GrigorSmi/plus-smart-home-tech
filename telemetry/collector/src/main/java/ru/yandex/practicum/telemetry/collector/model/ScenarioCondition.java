package ru.yandex.practicum.telemetry.collector.model;

import com.fasterxml.jackson.annotation.JsonIgnore;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import lombok.Getter;
import lombok.Setter;
import lombok.ToString;

@Getter
@Setter
@ToString
public class ScenarioCondition {

    @NotBlank
    private String sensorId;

    @NotNull
    private ConditionType type;

    @NotNull
    private ConditionOperation operation;

    private Object value;

    @JsonIgnore
    @AssertTrue(message = "Condition value must be an integer or boolean")
    public boolean isValueValid() {
        if (value == null || value instanceof Boolean || value instanceof Integer) {
            return true;
        }
        if (value instanceof Long longValue) {
            return longValue >= Integer.MIN_VALUE && longValue <= Integer.MAX_VALUE;
        }
        return false;
    }
}
