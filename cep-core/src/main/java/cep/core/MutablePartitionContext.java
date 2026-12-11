package cep.core;

import cep.api.model.InstanceState;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TreeMap;

/**
 * The single mutable state holder of a partition. Package-private: it never
 * escapes the core, only {@code PartitionSnapshot} does.
 *
 * <p>Normal processing mutates these maps in place (the single-writer model makes
 * that safe). Deep copies happen only when a snapshot is taken, not on every event.
 */
final class MutablePartitionContext {

    final int partitionId;
    /** Sorted by instanceId so serialization is deterministic without re-sorting. */
    final Map<String, InstanceState> instances = new TreeMap<>();
    /** Sorted by the four-part count key. */
    final Map<CountState.Key, CountState> counts = new TreeMap<>();
    DedupWindow dedup;   // replaced on restore: capacity comes from the snapshot

    boolean hasAcceptedEvent;
    long lastAcceptedEventTime;
    long instanceSequence;
    long stateVersion;

    MutablePartitionContext(int partitionId, int dedupCapacity) {
        this.partitionId = partitionId;
        this.dedup = new DedupWindow(dedupCapacity);
    }

    int countInstancesOf(String ruleId) {
        int n = 0;
        for (InstanceState s : instances.values()) {
            if (s.ruleId().equals(ruleId)) {
                n++;
            }
        }
        return n;
    }

    int countGroupsOf(String ruleId) {
        int n = 0;
        for (CountState.Key k : counts.keySet()) {
            if (k.ruleId().equals(ruleId)) {
                n++;
            }
        }
        return n;
    }

    /** Deterministic empty context, used by restore-on-failure paths and tests. */
    static MutablePartitionContext empty(int partitionId, int dedupCapacity) {
        return new MutablePartitionContext(partitionId, dedupCapacity);
    }

    /** Shallow copy of the scalars, used when a restore must be rolled back. */
    void copyScalarsFrom(MutablePartitionContext other) {
        this.hasAcceptedEvent = other.hasAcceptedEvent;
        this.lastAcceptedEventTime = other.lastAcceptedEventTime;
        this.instanceSequence = other.instanceSequence;
        this.stateVersion = other.stateVersion;
    }

    Map<String, InstanceState> instancesView() {
        return java.util.Collections.unmodifiableMap(new LinkedHashMap<>(instances));
    }
}
