package cep.api.model;

/**
 * Engine status plus internal counters. Not a metrics SPI: there is no MetricsSink in P1.
 *
 * <p>Two kinds of numbers live here and they must not be confused:
 * {@code stateVersion} is persisted business state (restored from the snapshot);
 * every other counter is a process-level diagnostic that restarts from zero after
 * a restore. Keeping diagnostics out of the snapshot avoids two definitions of
 * "the same number".
 */
public record EngineStatus(
        Lifecycle state,
        int partitions,
        long instances,
        long countGroups,
        long pendingTimers,
        long acceptedEvents,
        long duplicateDropped,
        long outOfOrderRejected,
        long badAttributeRejected,
        long countWindowOverflow,
        long sinkErrorSuppressed,
        long missingField,
        long stateVersion) {

    public enum Lifecycle {
        NEW, RUNNING, STOPPING, STOPPED, FAILED
    }
}
