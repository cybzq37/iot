package cep.api.model;

/**
 * State of one SEQUENCE instance. Only active instances are kept in the partition
 * map; terminal ones are removed and reported through effects.
 *
 * <p>{@code groupKey} and {@code partitionKey} are stored because the instance
 * indexes are keyed by {@code groupKey} while {@code groupByField} may point at an
 * attribute that is not retained anywhere else after the event is gone.
 */
public record InstanceState(
        String instanceId,
        String ruleId,
        int ruleVersion,
        String ruleChecksum,
        String partitionKey,
        String groupKey,
        long startEventTime,
        long lastEventTime,
        Status status,
        long stateVersion,
        long creationSeq,
        byte[] patternState,
        long occurrence) {

    public enum Status {
        CREATED, RUNNING, WAITING_EVENT, MATCHED, EXPIRED
    }

    public InstanceState {
        if (instanceId == null || ruleId == null || ruleChecksum == null
                || partitionKey == null || groupKey == null || status == null) {
            throw new IllegalArgumentException("E_INSTANCE_NULL_PART");
        }
        patternState = (patternState == null) ? new byte[0] : patternState.clone();
    }

    @Override
    public byte[] patternState() {
        return patternState.clone();
    }

    public InstanceState withStatus(Status next) {
        return new InstanceState(instanceId, ruleId, ruleVersion, ruleChecksum, partitionKey,
                groupKey, startEventTime, lastEventTime, next, stateVersion + 1, creationSeq,
                patternState, occurrence);
    }
}
