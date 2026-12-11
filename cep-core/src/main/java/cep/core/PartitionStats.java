package cep.core;

/** Internal counters of one partition, surfaced to the runtime for {@code EngineStatus}. */
public record PartitionStats(
        long acceptedEvents,
        long duplicateDropped,
        long outOfOrderRejected,
        long stateVersion,
        long instances,
        long countGroups,
        long pendingTimers) {
}
