package ru.yandex.practicum.telemetry.analyzer.model;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.OneToMany;
import jakarta.persistence.Table;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.util.HashSet;
import java.util.Set;

@Entity
@Table(name = "scenarios")
@Getter
@Setter
@NoArgsConstructor
public class Scenario {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    @Column(name = "id")
    private Long id;

    @Column(name = "hub_id")
    private String hubId;

    @Column(name = "name")
    private String name;

    @OneToMany(mappedBy = "scenario", cascade = jakarta.persistence.CascadeType.ALL, orphanRemoval = true)
    private Set<ScenarioCondition> conditions = new HashSet<>();

    @OneToMany(mappedBy = "scenario", cascade = jakarta.persistence.CascadeType.ALL, orphanRemoval = true)
    private Set<ScenarioAction> actions = new HashSet<>();

    public Scenario(String hubId, String name) {
        this.hubId = hubId;
        this.name = name;
    }

    public void addCondition(ScenarioCondition scenarioCondition) {
        conditions.add(scenarioCondition);
        scenarioCondition.setScenario(this);
    }

    public void addAction(ScenarioAction scenarioAction) {
        actions.add(scenarioAction);
        scenarioAction.setScenario(this);
    }

    public void clearConditionsAndActions() {
        conditions.clear();
        actions.clear();
    }
}
