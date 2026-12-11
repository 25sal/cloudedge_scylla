package de.hpi.bpt.scylla.plugin.multiinstance;

import de.hpi.bpt.scylla.exception.ScyllaRuntimeException;
import de.hpi.bpt.scylla.logger.DebugLogger;
import de.hpi.bpt.scylla.model.process.ProcessModel;
import de.hpi.bpt.scylla.model.process.graph.exception.MultipleStartNodesException;
import de.hpi.bpt.scylla.model.process.graph.exception.NoStartNodeException;
import de.hpi.bpt.scylla.model.process.graph.exception.NodeNotFoundException;
import de.hpi.bpt.scylla.model.process.node.MultiInstanceInfo;
import de.hpi.bpt.scylla.plugin_type.simulation.event.TaskBeginEventPluggable;
import de.hpi.bpt.scylla.simulation.ProcessInstance;
import de.hpi.bpt.scylla.simulation.ProcessSimulationComponents;
import de.hpi.bpt.scylla.simulation.SimulationModel;
import de.hpi.bpt.scylla.simulation.event.BPMNStartEvent;
import de.hpi.bpt.scylla.simulation.event.ScyllaEvent;
import de.hpi.bpt.scylla.simulation.event.TaskBeginEvent;
import de.hpi.bpt.scylla.simulation.event.TaskTerminateEvent;
import desmoj.core.simulator.TimeInstant;
import desmoj.core.simulator.TimeSpan;

/**
 * Starts the first round of a multi-instance sequential sub-process (e.g. a loop of federated
 * learning rounds): holds the sub-process node's own, default terminate event (mirroring how a
 * plain sub-process would be started), then starts round 0 as a child process instance. The
 * following rounds are chained, and the held terminate event is eventually resumed, by
 * {@link MultiInstanceSubprocessEEPlugin}.
 * <p>
 * This is self-contained and does not rely on {@code de.hpi.bpt.scylla.plugin.subprocess}, since
 * only multi-instance sub-processes are handled here.
 */
public class MultiInstanceSubprocessTBPlugin extends TaskBeginEventPluggable {

    @Override
    public String getName() {
        return MultiInstancePluginUtils.PLUGIN_NAME;
    }

    @Override
    public void eventRoutine(TaskBeginEvent desmojEvent, ProcessInstance processInstance) throws ScyllaRuntimeException {
        ProcessModel processModel = processInstance.getProcessModel();
        int nodeId = desmojEvent.getNodeId();

        ProcessModel subProcess = processModel.getSubProcesses().get(nodeId);
        MultiInstanceInfo info = processModel.getMultiInstanceActivities().get(nodeId);
        if (subProcess == null || info == null) {
            return;
        }

        if (!info.isSequential()) {
            throw new ScyllaRuntimeException("Parallel multi-instance subprocesses are not supported: " + nodeId);
        }
        int indexOfTaskTerminateEvent = 0;
        desmojEvent.getTimeSpanToNextEventMap().remove(indexOfTaskTerminateEvent);
        TaskTerminateEvent heldEvent = (TaskTerminateEvent) desmojEvent.getNextEventMap().remove(indexOfTaskTerminateEvent);
        MultiInstancePluginUtils.holdTerminateEvent(processInstance, nodeId, heldEvent);
        MultiInstancePluginUtils.setRoundIndex(processInstance, nodeId, 0);

        startRound(desmojEvent, desmojEvent.getSimulationComponents(), processInstance, subProcess, nodeId, 0);
    }

    static void startRound(ScyllaEvent desmojEvent, ProcessSimulationComponents simulationComponents,
            ProcessInstance processInstance, ProcessModel subProcess, int nodeId, int roundIndex)
            throws ScyllaRuntimeException {
        String source = desmojEvent.getSource();
        SimulationModel model = (SimulationModel) desmojEvent.getModel();
        TimeInstant currentSimulationTime = model.presentTime();
        boolean showInTrace = model.traceIsOn();
        int processInstanceId = processInstance.getId();

        try {
            ProcessSimulationComponents desmojObjectsOfSubProcess = simulationComponents.getChildren().get(nodeId);
            if (desmojObjectsOfSubProcess == null) {
                throw new ScyllaRuntimeException("Missing simulation configuration for subprocess " + subProcess.getId());
            }
            Integer startNodeId = subProcess.getStartNode();
            ProcessInstance roundInstance = new ProcessInstance(model, subProcess, processInstanceId, showInTrace);
            roundInstance.setParent(processInstance);
            ScyllaEvent roundStartEvent = new BPMNStartEvent(model, source, currentSimulationTime,
                    desmojObjectsOfSubProcess, roundInstance, startNodeId);

            int index = desmojEvent.getNewEventIndex();
            desmojEvent.getNextEventMap().put(index, roundStartEvent);
            desmojEvent.getTimeSpanToNextEventMap().put(index, new TimeSpan(0));
        }
        catch (NodeNotFoundException | MultipleStartNodesException | NoStartNodeException e) {
            DebugLogger.error(e.getMessage());
            DebugLogger.log("Start node of process model " + subProcess.getId() + " not found, round " + roundIndex + ".");
            throw new ScyllaRuntimeException("Start node of process model " + subProcess.getId() + " not found.");
        }
    }
}
