package de.hpi.bpt.scylla.plugin.multiinstance;

import java.util.List;
import java.util.Set;

import de.hpi.bpt.scylla.exception.ScyllaRuntimeException;
import de.hpi.bpt.scylla.exception.ScyllaValidationException;
import de.hpi.bpt.scylla.model.process.ProcessModel;
import de.hpi.bpt.scylla.model.process.graph.exception.NodeNotFoundException;
import de.hpi.bpt.scylla.model.process.node.MultiInstanceInfo;
import de.hpi.bpt.scylla.plugin_type.simulation.event.TaskTerminateEventPluggable;
import de.hpi.bpt.scylla.simulation.ProcessInstance;
import de.hpi.bpt.scylla.simulation.event.ScyllaEvent;
import de.hpi.bpt.scylla.simulation.event.TaskEnableEvent;
import de.hpi.bpt.scylla.simulation.event.TaskTerminateEvent;
import de.hpi.bpt.scylla.simulation.utils.SimulationUtils;
import desmoj.core.simulator.TimeSpan;

/**
 * Joins the N forked instances of a multi-instance task (see {@link MultiInstanceTaskFork}):
 * every forked instance's own, default continuation is suppressed; only once the last instance
 * (in parallel: the last to complete; in sequential: the one with index {@code loopCardinality - 1})
 * terminates, the single, real continuation of the multi-instance activity is created.
 */
public class MultiInstanceJoinPlugin extends TaskTerminateEventPluggable {

    @Override
    public String getName() {
        return MultiInstancePluginUtils.PLUGIN_NAME;
    }

    @Override
    public void eventRoutine(TaskTerminateEvent event, ProcessInstance processInstance) throws ScyllaRuntimeException {
        Integer index = event.getMultiInstanceIndex();
        if (index == null) {
            return;
        }
        ProcessModel processModel = processInstance.getProcessModel();
        int nodeId = event.getNodeId();
        MultiInstanceInfo info = processModel.getMultiInstanceActivities().get(nodeId);
        if (info == null) {
            return;
        }

        if (info.isSequential()) {
            int nextIndex = index + 1;
            if (nextIndex < info.getLoopCardinality()) {
                TaskEnableEvent next = MultiInstanceTaskFork.newInstance(event, processInstance, nextIndex);
                int slot = event.getNewEventIndex();
                event.getNextEventMap().put(slot, next);
                event.getTimeSpanToNextEventMap().put(slot, new TimeSpan(0));
                return;
            }
        }
        else {
            int completed = MultiInstancePluginUtils.recordParallelCompletion(processInstance, nodeId);
            if (completed < info.getLoopCardinality()) {
                return;
            }
            MultiInstancePluginUtils.clearParallelCompletions(processInstance, nodeId);
        }

        try {
            Set<Integer> idsOfNextNodes = processModel.getIdsOfNextNodes(nodeId);
            if (idsOfNextNodes.size() != 1) {
                throw new ScyllaValidationException(
                        "Multi-instance task " + nodeId + " does not have 1 successor, but " + idsOfNextNodes.size() + ".");
            }
            int nextNodeId = idsOfNextNodes.iterator().next();
            List<ScyllaEvent> events = SimulationUtils.createEventsForNextNode(event, event.getSimulationComponents(),
                    processInstance, nextNodeId);
            for (ScyllaEvent next : events) {
                int slot = event.getNewEventIndex();
                event.getNextEventMap().put(slot, next);
                event.getTimeSpanToNextEventMap().put(slot, new TimeSpan(0));
            }
        }
        catch (NodeNotFoundException | ScyllaValidationException e) {
            throw new ScyllaRuntimeException(e.getMessage());
        }
    }
}
