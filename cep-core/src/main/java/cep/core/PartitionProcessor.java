package cep.core;

import cep.api.exception.RuleInUseException;
import cep.api.exception.SnapshotException;
import cep.api.model.InstanceSignal;
import cep.api.model.PartitionSnapshot;
import cep.api.model.ProcessResult;

/**
 * The only public entry of the kernel. Not thread safe: one writer at a time.
 *
 * <p>Deterministic: the same signal sequence and the same {@code processingTime}
 * sequence must produce byte-identical snapshots.
 */
public interface PartitionProcessor {

    ProcessResult process(InstanceSignal signal, long processingTime);

    /** No-op in P1; the field is reserved for P2. */
    void advanceWatermark(long nowEpochMillis);

    /** Removes a rule. Fails while it still owns instances or COUNT state. */
    void unregisterRule(String ruleId) throws RuleInUseException;

    /** Closes rule registration; called after a successful restore. */
    void closeRegistration();

    PartitionSnapshot snapshot() throws SnapshotException;

    void restore(PartitionSnapshot snapshot) throws SnapshotException;

    /** Counters for {@code EngineStatus}; the runtime aggregates them. */
    PartitionStats stats();
}
