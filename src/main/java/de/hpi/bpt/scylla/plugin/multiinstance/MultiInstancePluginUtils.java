package de.hpi.bpt.scylla.plugin.multiinstance;

import java.util.HashMap;
import java.util.Map;
import java.util.WeakHashMap;

import de.hpi.bpt.scylla.simulation.ProcessInstance;
import de.hpi.bpt.scylla.simulation.event.TaskTerminateEvent;

/**
 * Shared bookkeeping for the multi-instance plugin, keyed by process instance and node id.
 * Weak keys let bookkeeping vanish together with the process instance it belongs to.
 */
final class MultiInstancePluginUtils {

    static final String PLUGIN_NAME = "MultiInstance";

    // how many parallel forked instances of a task have completed so far
    private static final Map<ProcessInstance, Map<Integer, Integer>> PARALLEL_COMPLETIONS = new WeakHashMap<>();

    // 0-based index of the round currently running for a sequential multi-instance sub-process
    private static final Map<ProcessInstance, Map<Integer, Integer>> ROUND_INDEX = new WeakHashMap<>();

    // the sub-process's own terminate event, held until all of its rounds have completed
    private static final Map<ProcessInstance, Map<Integer, TaskTerminateEvent>> HELD_TERMINATE_EVENTS = new WeakHashMap<>();

    private MultiInstancePluginUtils() {
    }

    /** Walks up to the root process instance, i.e. the one with no parent. */
    static ProcessInstance rootOf(ProcessInstance processInstance) {
        ProcessInstance current = processInstance;
        while (current.getParent() != null) {
            current = current.getParent();
        }
        return current;
    }

    /** Records one more completed parallel instance and returns the new completion count. */
    static int recordParallelCompletion(ProcessInstance processInstance, int nodeId) {
        Map<Integer, Integer> perNode = PARALLEL_COMPLETIONS.computeIfAbsent(processInstance, each -> new HashMap<>());
        return perNode.merge(nodeId, 1, Integer::sum);
    }

    static void clearParallelCompletions(ProcessInstance processInstance, int nodeId) {
        Map<Integer, Integer> perNode = PARALLEL_COMPLETIONS.get(processInstance);
        if (perNode != null) {
            perNode.remove(nodeId);
        }
    }

    static void setRoundIndex(ProcessInstance parentProcessInstance, int nodeId, int roundIndex) {
        ROUND_INDEX.computeIfAbsent(parentProcessInstance, each -> new HashMap<>()).put(nodeId, roundIndex);
    }

    static Integer getRoundIndex(ProcessInstance parentProcessInstance, int nodeId) {
        Map<Integer, Integer> perNode = ROUND_INDEX.get(parentProcessInstance);
        return perNode == null ? null : perNode.get(nodeId);
    }

    static void clearRoundIndex(ProcessInstance parentProcessInstance, int nodeId) {
        Map<Integer, Integer> perNode = ROUND_INDEX.get(parentProcessInstance);
        if (perNode != null) {
            perNode.remove(nodeId);
        }
    }

    static void holdTerminateEvent(ProcessInstance parentProcessInstance, int nodeId, TaskTerminateEvent event) {
        HELD_TERMINATE_EVENTS.computeIfAbsent(parentProcessInstance, each -> new HashMap<>()).put(nodeId, event);
    }

    static TaskTerminateEvent takeHeldTerminateEvent(ProcessInstance parentProcessInstance, int nodeId) {
        Map<Integer, TaskTerminateEvent> perNode = HELD_TERMINATE_EVENTS.get(parentProcessInstance);
        return perNode == null ? null : perNode.remove(nodeId);
    }
}
