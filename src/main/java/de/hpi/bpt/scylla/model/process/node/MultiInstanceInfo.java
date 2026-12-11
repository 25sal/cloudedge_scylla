package de.hpi.bpt.scylla.model.process.node;

/**
 * Parsed {@code bpmn:multiInstanceLoopCharacteristics} of a task or sub-process: how many instances
 * are created (loop cardinality, a literal, positive integer) and whether they run one after
 * another ({@code isSequential="true"}) or all at once ({@code isSequential="false"}, the default).
 */
public final class MultiInstanceInfo {

    private final int loopCardinality;
    private final boolean sequential;

    public MultiInstanceInfo(int loopCardinality, boolean sequential) {
        if (loopCardinality <= 0) {
            throw new IllegalArgumentException("loopCardinality must be a positive integer, was " + loopCardinality);
        }
        this.loopCardinality = loopCardinality;
        this.sequential = sequential;
    }

    /** Number of instances to create (N). */
    public int getLoopCardinality() {
        return loopCardinality;
    }

    /** True if instances run one after another, false if they run in parallel. */
    public boolean isSequential() {
        return sequential;
    }

    @Override
    public String toString() {
        return "MultiInstanceInfo[cardinality=" + loopCardinality + ", sequential=" + sequential + "]";
    }
}
