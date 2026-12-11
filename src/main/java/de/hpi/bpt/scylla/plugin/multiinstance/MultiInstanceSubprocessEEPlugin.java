package de.hpi.bpt.scylla.plugin.multiinstance;

import de.hpi.bpt.scylla.exception.ScyllaRuntimeException;
import de.hpi.bpt.scylla.model.process.ProcessModel;
import de.hpi.bpt.scylla.model.process.node.MultiInstanceInfo;
import de.hpi.bpt.scylla.plugin_type.simulation.event.BPMNEndEventPluggable;
import de.hpi.bpt.scylla.simulation.ProcessInstance;
import de.hpi.bpt.scylla.simulation.event.BPMNEndEvent;
import de.hpi.bpt.scylla.simulation.event.TaskCancelEvent;
import de.hpi.bpt.scylla.simulation.event.TaskTerminateEvent;
import desmoj.core.simulator.EventAbstract;
import desmoj.core.simulator.TimeSpan;

/**
 * Completes one round of a multi-instance sequential sub-process started by
 * {@link MultiInstanceSubprocessTBPlugin}: if more rounds remain, starts the next one; otherwise
 * resumes the parent flow and re-attaches the sub-process node's held terminate event.
 */
public class MultiInstanceSubprocessEEPlugin extends BPMNEndEventPluggable {

    @Override
    public String getName() {
        return MultiInstancePluginUtils.PLUGIN_NAME;
    }

    @Override
    public void eventRoutine(BPMNEndEvent desmojEvent, ProcessInstance processInstance) throws ScyllaRuntimeException {
        ProcessModel processModel = processInstance.getProcessModel();
        ProcessModel parentModel = processModel.getParent();
        if (parentModel == null || !processInstanceIsCompleted(processInstance)) {
            return;
        }
        int nodeIdInParent = processModel.getNodeIdInParent();
        MultiInstanceInfo info = parentModel.getMultiInstanceActivities().get(nodeIdInParent);
        if (info == null) {
            return;
        }

        ProcessInstance parentProcessInstance = processInstance.getParent();
        Integer currentRound = MultiInstancePluginUtils.getRoundIndex(parentProcessInstance, nodeIdInParent);
        if (currentRound == null) {
            return;
        }

        int nextRound = currentRound + 1;
        if (nextRound < info.getLoopCardinality()) {
            MultiInstancePluginUtils.setRoundIndex(parentProcessInstance, nodeIdInParent, nextRound);
            MultiInstanceSubprocessTBPlugin.startRound(desmojEvent,
                    desmojEvent.getSimulationComponents().getParent(), parentProcessInstance,
                    processModel, nodeIdInParent, nextRound);
            return;
        }

        MultiInstancePluginUtils.clearRoundIndex(parentProcessInstance, nodeIdInParent);
        TaskTerminateEvent heldEvent = MultiInstancePluginUtils.takeHeldTerminateEvent(parentProcessInstance,
                nodeIdInParent);
        if (heldEvent == null) {
            throw new ScyllaRuntimeException("Missing held terminate event for subprocess " + nodeIdInParent);
        }
        int index = desmojEvent.getNewEventIndex();
        desmojEvent.getNextEventMap().put(index, heldEvent);
        desmojEvent.getTimeSpanToNextEventMap().put(index, new TimeSpan(0));
    }

    private boolean processInstanceIsCompleted(ProcessInstance processInstance) {
        for (EventAbstract event : processInstance.getScheduledEvents()) {
            if (!(event instanceof TaskCancelEvent)) {
                return false;
            }
        }
        return true;
    }
}
