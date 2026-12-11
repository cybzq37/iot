package cep.api.model;

/**
 * Opaque, deeply immutable snapshot of one partition.
 * The record itself is only shallowly immutable, so {@code byte[]} is cloned
 * on the way in and on the way out.
 */
public record PartitionSnapshot(int formatVersion, int partitionId, byte[] data) {

    public PartitionSnapshot {
        if (data == null) {
            throw new IllegalArgumentException("E_SNAPSHOT_NULL");
        }
        data = data.clone();
    }

    @Override
    public byte[] data() {
        return data.clone();
    }

    public int size() {
        return data.length;
    }
}
