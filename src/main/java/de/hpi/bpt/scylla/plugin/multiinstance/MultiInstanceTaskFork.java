package de.hpi.bpt.scylla.plugin.multiinstance;

import de.hpi.bpt.scylla.exception.ScyllaRuntimeException;
import de.hpi.bpt.scylla.model.process.node.MultiInstanceInfo;
import de.hpi.bpt.scylla.simulation.ProcessInstance;
import de.hpi.bpt.scylla.simulation.SimulationModel;
import de.hpi.bpt.scylla.simulation.event.ScyllaEvent;
import de.hpi.bpt.scylla.simulation.event.TaskEnableEvent;
import de.hpi.bpt.scylla.simulation.utils.SimulationUtils;
import desmoj.core.simulator.TimeInstant;
import desmoj.core.simulator.TimeSpan;

/**
 * Forks a multi-instance task's single, representative {@link TaskEnableEvent} into N independent
 * instances, each identified by an explicit 0-based {@link de.hpi.bpt.scylla.simulation.event.ScyllaEvent#getMultiInstanceIndex()}.
 * Parallel instances are all scheduled immediately; sequential instances are scheduled one at a time,
 * the next one being created by {@link MultiInstanceJoinPlugin} once the previous one has terminated.
 * <p>
 * This is invoked directly from {@link TaskEnableEvent#eventRoutine(ProcessInstance)} (not through the
 * plugin loader), because the default single-instance resource polling and begin-event creation must be
 * skipped entirely, before it happens, for every forked instance to be independent.
 */
public final class MultiInstanceTaskFork {

    private MultiInstanceTaskFork() {
    }

    public static void fork(TaskEnableEvent representative, ProcessInstance processInstance, MultiInstanceInfo info)
            throws ScyllaRuntimeException {
        if (info.isSequential()) {
            SimulationUtils.scheduleEvent(newInstance(representative, processInstance, 0), new TimeSpan(0));
        }
        else {
            for (int index = 0; index < info.getLoopCardinality(); index++) {
                SimulationUtils.scheduleEvent(newInstance(representative, processInstance, index), new TimeSpan(0));
            }
        }
    }

    /** Creates the next sequential instance; used by {@link MultiInstanceJoinPlugin} once the previous one terminates. */
    static TaskEnableEvent newInstance(ScyllaEvent representative, ProcessInstance processInstance, int index) {
        SimulationModel model = (SimulationModel) representative.getModel();
        TimeInstant currentSimulationTime = model.presentTime();
        TaskEnableEvent instance = new TaskEnableEvent(model, representative.getSource(), currentSimulationTime,
                representative.getSimulationComponents(), processInstance, representative.getNodeId());
        instance.setMultiInstanceIndex(index);
        return instance;
    }
}
