package de.hpi.bpt.scylla.plugin.affinity;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Collections;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import de.hpi.bpt.scylla.model.process.ProcessModel;
import de.hpi.bpt.scylla.model.process.node.TaskType;
import de.hpi.bpt.scylla.simulation.ProcessInstance;
import de.hpi.bpt.scylla.simulation.ResourceObject;
import de.hpi.bpt.scylla.simulation.SimulationModel;
import de.hpi.bpt.scylla.simulation.event.ScyllaEvent;
import de.hpi.bpt.scylla.simulation.event.TaskBeginEvent;
import de.hpi.bpt.scylla.simulation.event.TaskEnableEvent;
import de.hpi.bpt.scylla.simulation.event.TaskTerminateEvent;
import de.hpi.bpt.scylla.simulation.utils.SimulationUtils;
import desmoj.core.simulator.Experiment;
import desmoj.core.simulator.TimeInstant;

/**
 * Exercises {@link ScyllaEvent}'s multi-instance index bookkeeping and how
 * {@link AffinityHistory} keys on it together with the root process instance, which is what lets
 * a forked instance of a multi-instance activity (e.g. a federated-learning client) keep its
 * resource affinity across process instances (e.g. across loop rounds).
 */
public class TokenAffinityEventTests {
    private static class TestModel extends SimulationModel {
        TestModel() {
            super(null, "multi-instance-affinity-test", false, false);
        }

        @Override
        public void init() {
        }
    }

    private static class TestEnableEvent extends TaskEnableEvent {
        TestEnableEvent(TestModel model, ProcessInstance processInstance) {
            super(model, "source", new TimeInstant(0), null, processInstance, 1);
        }

        TaskBeginEvent begin() {
            return createBeginEvent();
        }
    }

    private ProcessInstance newProcessInstance(TestModel model, ProcessModel process, int id) {
        return new ProcessInstance(model, process, id, false);
    }

    @Test
    public void multiInstanceIndexFollowsOwnLifecycleButNotFlowAfterJoin() throws Exception {
        TestModel model = new TestModel();
        Experiment experiment = new Experiment("multi-instance-affinity-test", false);
        model.connectToExperiment(experiment);
        Map<Integer, TaskType> tasks = Collections.singletonMap(1, TaskType.DEFAULT);
        ProcessModel process = new ProcessModel("process", null, null, Collections.singletonMap(1, "task"),
                Collections.singletonMap("task", 1), Collections.singletonMap(1, "Task"),
                Collections.emptyMap(), Collections.emptyMap(), tasks, Collections.emptyMap(), Collections.emptyMap());
        ProcessInstance instance = newProcessInstance(model, process, 1);
        ProcessInstance otherInstance = newProcessInstance(model, process, 2);

        TestEnableEvent first = new TestEnableEvent(model, instance);
        TestEnableEvent second = new TestEnableEvent(model, instance);
        // DESMO-J deduplicates event names regardless of the multi-instance index.
        assertNotEquals(first.getName(), second.getName());

        first.setMultiInstanceIndex(0);
        second.setMultiInstanceIndex(1);
        TaskBeginEvent firstBegin = first.begin();
        TaskBeginEvent secondBegin = second.begin();
        // The begin event of a forked instance inherits that instance's own index.
        assertEquals(Integer.valueOf(0), firstBegin.getMultiInstanceIndex());
        assertEquals(Integer.valueOf(1), secondBegin.getMultiInstanceIndex());

        // inheritMultiInstanceIndex only fills in a still-unset index (own lifecycle chain).
        TaskTerminateEvent terminate = new TaskTerminateEvent(model, "source", new TimeInstant(0), null, instance, 1);
        terminate.inheritMultiInstanceIndex(firstBegin);
        assertEquals(Integer.valueOf(0), terminate.getMultiInstanceIndex());
        terminate.setMultiInstanceIndex(99);
        terminate.inheritMultiInstanceIndex(secondBegin);
        assertEquals(Integer.valueOf(99), terminate.getMultiInstanceIndex());

        // The multi-instance index must not leak into arbitrary downstream flow after a join.
        List<ScyllaEvent> events = SimulationUtils.createEventsForNextNode(terminate, null, instance, 1);
        assertNull(events.get(0).getMultiInstanceIndex());

        ResourceObject firstResource = new ResourceObject("client", "one");
        ResourceObject secondResource = new ResourceObject("client", "two");
        AffinityHistory.of(instance, 0).record(1, Collections.singleton(firstResource));
        AffinityHistory.of(instance, 1).record(1, Collections.singleton(secondResource));
        assertEquals(Collections.singleton(firstResource), AffinityHistory.find(instance, 0).resourcesOf(1));
        assertEquals(Collections.singleton(secondResource), AffinityHistory.find(instance, 1).resourcesOf(1));
        // Histories are isolated per root process instance...
        assertTrue(AffinityHistory.find(otherInstance, 0).resourcesOf(1).isEmpty());
        // ...and per instance index, including the "no index" (non-multi-instance) bucket.
        assertTrue(AffinityHistory.find(instance, null).resourcesOf(1).isEmpty());
    }

    @Test
    public void historyPersistsAcrossChildProcessInstancesOfTheSameRoot() {
        TestModel model = new TestModel();
        Experiment experiment = new Experiment("multi-instance-affinity-test-2", false);
        model.connectToExperiment(experiment);
        Map<Integer, TaskType> tasks = Collections.singletonMap(1, TaskType.DEFAULT);
        ProcessModel process = new ProcessModel("process", null, null, Collections.singletonMap(1, "task"),
                Collections.singletonMap("task", 1), Collections.singletonMap(1, "Task"),
                Collections.emptyMap(), Collections.emptyMap(), tasks, Collections.emptyMap(), Collections.emptyMap());
        ProcessInstance root = newProcessInstance(model, process, 1);

        ResourceObject client7 = new ResourceObject("client", "seven");
        // Each round of a sequential multi-instance sub-process is a fresh child ProcessInstance,
        // but affinity recorded against it must be visible via the stable root instance...
        ProcessInstance round1 = newProcessInstance(model, process, 2);
        round1.setParent(root);
        AffinityHistory.of(round1, 7).record(1, Collections.singleton(client7));

        // ...from a *different* child instance of a later round of the very same root.
        ProcessInstance round2 = newProcessInstance(model, process, 3);
        round2.setParent(root);
        assertEquals(Collections.singleton(client7), AffinityHistory.find(round2, 7).resourcesOf(1));

        // A child of an unrelated root instance must not see it.
        ProcessInstance unrelatedRoot = newProcessInstance(model, process, 4);
        ProcessInstance unrelatedChild = newProcessInstance(model, process, 5);
        unrelatedChild.setParent(unrelatedRoot);
        assertTrue(AffinityHistory.find(unrelatedChild, 7).resourcesOf(1).isEmpty());

        ProcessModel otherScope = new ProcessModel("other", null, null, Collections.singletonMap(1, "other-task"),
                Collections.singletonMap("other-task", 1), Collections.singletonMap(1, "Other task"),
                Collections.emptyMap(), Collections.emptyMap(), tasks, Collections.emptyMap(), Collections.emptyMap());
        ProcessInstance siblingScope = newProcessInstance(model, otherScope, 6);
        siblingScope.setParent(root);
        assertTrue(AffinityHistory.find(siblingScope, 7).resourcesOf(1).isEmpty());
        assertTrue(AffinityHistory.find(round2, null).resourcesOf(1).isEmpty());
    }
}
