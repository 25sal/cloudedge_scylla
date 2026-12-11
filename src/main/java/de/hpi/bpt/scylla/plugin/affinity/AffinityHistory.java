package de.hpi.bpt.scylla.plugin.affinity;

import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.WeakHashMap;

import de.hpi.bpt.scylla.simulation.ProcessInstance;
import de.hpi.bpt.scylla.simulation.ResourceObject;
import de.hpi.bpt.scylla.model.process.ProcessModel;

/**
 * Resources that executed the tasks of one process instance, keyed by (root process instance,
 * activity node id, instance number) so that forked instances of a multi-instance activity (e.g.
 * one per federated-learning client) each keep their own affinity history, and that history
 * persists across loop rounds since the root process instance is stable across rounds while a
 * per-round process instance is not.
 */
final class AffinityHistory {

    // weak keys: histories vanish with their root process instance, so no reset between
    // simulation runs is needed
    private static final Map<ProcessInstance, AffinityHistory> HISTORIES = new WeakHashMap<ProcessInstance, AffinityHistory>();
    private static final AffinityHistory EMPTY = new AffinityHistory();

    private final Map<Integer, Set<ResourceObject>> lastResourcesPerNode = new HashMap<Integer, Set<ResourceObject>>();
    private Set<ResourceObject> previous = Collections.emptySet();
    private final Map<Integer, AffinityHistory> instances = new HashMap<Integer, AffinityHistory>();
    private final Map<ProcessModel, AffinityHistory> modelScopes = new HashMap<ProcessModel, AffinityHistory>();

    /**
     * @param instanceIndex 0-based index of the forked instance of a multi-instance activity the
     *            event belongs to, or {@code null} if it does not belong to one.
     */
    static AffinityHistory of(ProcessInstance processInstance, Integer instanceIndex) {
        ProcessInstance scope = instanceIndex == null ? processInstance : rootOf(processInstance);
        AffinityHistory history = HISTORIES.computeIfAbsent(scope, each -> new AffinityHistory());
        return instanceIndex == null ? history : history.modelScopes
                .computeIfAbsent(processInstance.getProcessModel(), each -> new AffinityHistory())
                .forInstance(instanceIndex);
    }

    /** Read-only access that does not create a history. */
    static AffinityHistory find(ProcessInstance processInstance, Integer instanceIndex) {
        ProcessInstance scope = instanceIndex == null ? processInstance : rootOf(processInstance);
        AffinityHistory history = HISTORIES.get(scope);
        if (history == null || instanceIndex == null) {
            return history == null ? EMPTY : history;
        }
        AffinityHistory modelHistory = history.modelScopes.get(processInstance.getProcessModel());
        return modelHistory == null ? EMPTY : modelHistory.findInstance(instanceIndex);
    }

    /** Walks up to the root process instance, i.e. the one with no parent (stable across e.g. loop rounds). */
    private static ProcessInstance rootOf(ProcessInstance processInstance) {
        ProcessInstance current = processInstance;
        while (current.getParent() != null) {
            current = current.getParent();
        }
        return current;
    }

    AffinityHistory forInstance(Integer instanceIndex) {
        return instanceIndex == null ? this : instances.computeIfAbsent(instanceIndex, each -> new AffinityHistory());
    }

    private AffinityHistory findInstance(Integer instanceIndex) {
        return instanceIndex == null ? this : instances.getOrDefault(instanceIndex, EMPTY);
    }

    void record(int nodeId, Set<ResourceObject> resources) {
        Set<ResourceObject> copy = new HashSet<ResourceObject>(resources);
        lastResourcesPerNode.put(nodeId, copy);
        previous = copy;
    }

    Set<ResourceObject> resourcesOf(int nodeId) {
        return lastResourcesPerNode.getOrDefault(nodeId, Collections.<ResourceObject>emptySet());
    }

    Set<ResourceObject> previous() {
        return previous;
    }
}
