package cep.core;

import cep.api.exception.SnapshotException;
import cep.api.model.InstanceState;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.Deque;
import java.util.Map;
import java.util.zip.CRC32;

/**
 * Hand-written binary codec (spec 6.3.1). No Java serialization, no protobuf.
 *
 * <pre>
 * header (24 bytes, little-endian)
 *   0..3   magic "CEP1"
 *   4..7   formatVersion  int32
 *   8..11  partitionId    int32
 *   12..19 payloadLength  int64
 *   20..23 payloadCrc32   uint32
 * payload
 *   ruleSetFingerprint(32) coreConfigFingerprint(32) stateVersion(i64)
 *   hasAccepted(u8) lastAcceptedEventTime(i64) instanceSequence(i64)
 *   instances(u32 + entries) counts(u32 + entries) dedup
 * </pre>
 */
final class PartitionCodec {

    static final int FORMAT_VERSION = 1;
    static final int HEADER_SIZE = 24;
    private static final byte[] MAGIC = {'C', 'E', 'P', '1'};

    private final int maxWindowEventsPerGroup;

    PartitionCodec(int maxWindowEventsPerGroup) {
        this.maxWindowEventsPerGroup = maxWindowEventsPerGroup;
    }

    byte[] encode(MutablePartitionContext ctx, byte[] ruleFp, byte[] configFp) {
        byte[] payload = encodePayload(ctx, ruleFp, configFp);
        CRC32 crc = new CRC32();
        crc.update(payload);

        ByteArrayOutputStream out = new ByteArrayOutputStream(HEADER_SIZE + payload.length);
        out.writeBytes(MAGIC);
        writeInt(out, FORMAT_VERSION);
        writeInt(out, ctx.partitionId);
        writeLong(out, payload.length);
        writeInt(out, (int) crc.getValue());
        out.writeBytes(payload);
        return out.toByteArray();
    }

    private byte[] encodePayload(MutablePartitionContext ctx, byte[] ruleFp, byte[] configFp) {
        ByteArrayOutputStream out = new ByteArrayOutputStream(512);
        out.writeBytes(ruleFp);
        out.writeBytes(configFp);
        writeLong(out, ctx.stateVersion);
        out.write(ctx.hasAcceptedEvent ? 1 : 0);
        writeLong(out, ctx.lastAcceptedEventTime);
        writeLong(out, ctx.instanceSequence);

        writeInt(out, ctx.instances.size());
        for (Map.Entry<String, InstanceState> e : ctx.instances.entrySet()) {
            InstanceState s = e.getValue();
            writeString(out, s.instanceId());
            writeString(out, s.ruleId());
            writeInt(out, s.ruleVersion());
            out.writeBytes(Fingerprints.hexToBytes(s.ruleChecksum()));
            writeString(out, s.partitionKey());
            writeString(out, s.groupKey());
            writeLong(out, s.startEventTime());
            writeLong(out, s.lastEventTime());
            out.write(statusByte(s.status()));
            writeLong(out, s.stateVersion());
            writeLong(out, s.creationSeq());
            byte[] pattern = s.patternState();
            writeInt(out, pattern.length);
            out.writeBytes(pattern);
        }

        writeInt(out, ctx.counts.size());
        for (Map.Entry<CountState.Key, CountState> e : ctx.counts.entrySet()) {
            CountState.Key k = e.getKey();
            CountState st = e.getValue();
            writeString(out, k.ruleId());
            writeInt(out, k.ruleVersion());
            out.writeBytes(Fingerprints.hexToBytes(k.ruleChecksum()));
            writeString(out, k.groupKey());
            writeLong(out, st.lastEventTime());
            writeInt(out, st.size());
            for (Long t : st.queue()) {
                writeLong(out, t);
            }
        }

        writeInt(out, ctx.dedup.capacity());
        writeInt(out, ctx.dedup.size());
        for (Map.Entry<DedupWindow.Key, Long> e : ctx.dedup.entries()) {
            writeString(out, e.getKey().partitionKey());
            writeString(out, e.getKey().eventId());
            writeLong(out, e.getValue());
        }
        return out.toByteArray();
    }

    Decoded decode(byte[] bytes, int expectedPartitionId) throws SnapshotException {
        if (bytes == null || bytes.length < HEADER_SIZE) {
            throw new SnapshotException("SNAPSHOT_CORRUPTED", "shorter than header");
        }
        if (!Arrays.equals(MAGIC, Arrays.copyOfRange(bytes, 0, 4))) {
            throw new SnapshotException("SNAPSHOT_CORRUPTED", "bad magic");
        }
        Reader r = new Reader(bytes, 4);
        int formatVersion = r.readInt();
        if (formatVersion != FORMAT_VERSION) {
            throw new SnapshotException("SNAPSHOT_CORRUPTED", "formatVersion=" + formatVersion);
        }
        int partitionId = r.readInt();
        if (partitionId != expectedPartitionId) {
            throw new SnapshotException("SNAPSHOT_CORRUPTED",
                    "partitionId=" + partitionId + " expected=" + expectedPartitionId);
        }
        long payloadLength = r.readLong();
        if (payloadLength != bytes.length - HEADER_SIZE) {
            throw new SnapshotException("SNAPSHOT_CORRUPTED",
                    "payloadLength=" + payloadLength + " actual=" + (bytes.length - HEADER_SIZE));
        }
        int expectedCrc = r.readInt();
        byte[] payload = Arrays.copyOfRange(bytes, HEADER_SIZE, bytes.length);
        CRC32 crc = new CRC32();
        crc.update(payload);
        if ((int) crc.getValue() != expectedCrc) {
            throw new SnapshotException("SNAPSHOT_CORRUPTED", "crc mismatch");
        }
        return decodePayload(payload, partitionId);
    }

    private Decoded decodePayload(byte[] payload, int partitionId) throws SnapshotException {
        Reader r = new Reader(payload, 0);
        byte[] ruleFp = r.readBytes(32);
        byte[] configFp = r.readBytes(32);

        MutablePartitionContext ctx = new MutablePartitionContext(partitionId, 1);
        ctx.stateVersion = r.readLong();
        ctx.hasAcceptedEvent = r.readByte() != 0;
        ctx.lastAcceptedEventTime = r.readLong();
        ctx.instanceSequence = r.readLong();

        int instanceCount = r.readInt();
        for (int i = 0; i < instanceCount; i++) {
            String instanceId = r.readString();
            String ruleId = r.readString();
            int ruleVersion = r.readInt();
            String ruleChecksum = Fingerprints.bytesToHex(r.readBytes(32));
            String partitionKey = r.readString();
            String groupKey = r.readString();
            long startEventTime = r.readLong();
            long lastEventTime = r.readLong();
            InstanceState.Status status = statusOf(r.readByte());
            long stateVersion = r.readLong();
            long creationSeq = r.readLong();
            byte[] pattern = r.readBytes(r.readInt());
            InstanceState s = new InstanceState(instanceId, ruleId, ruleVersion, ruleChecksum,
                    partitionKey, groupKey, startEventTime, lastEventTime, status, stateVersion,
                    creationSeq, pattern, 0L);
            if (ctx.instances.put(instanceId, s) != null) {
                throw new SnapshotException("SNAPSHOT_CORRUPTED", "duplicate instanceId " + instanceId);
            }
        }

        int countEntries = r.readInt();
        for (int i = 0; i < countEntries; i++) {
            CountState.Key key = new CountState.Key(r.readString(), r.readInt(),
                    Fingerprints.bytesToHex(r.readBytes(32)), r.readString());
            long lastEventTime = r.readLong();
            int queueLen = r.readInt();
            if (queueLen > maxWindowEventsPerGroup) {
                throw new SnapshotException("SNAPSHOT_CORRUPTED",
                        "queueLength " + queueLen + " > " + maxWindowEventsPerGroup);
            }
            CountState st = new CountState(key);
            st.lastEventTime(lastEventTime);
            for (int j = 0; j < queueLen; j++) {
                st.queue().addLast(r.readLong());
            }
            if (ctx.counts.put(key, st) != null) {
                throw new SnapshotException("SNAPSHOT_CORRUPTED", "duplicate count key " + key);
            }
        }

        int dedupCapacity = r.readInt();
        int dedupSize = r.readInt();
        if (dedupSize > dedupCapacity) {
            throw new SnapshotException("SNAPSHOT_CORRUPTED", "dedup size > capacity");
        }
        MutablePartitionContext withDedup = new MutablePartitionContext(partitionId, dedupCapacity);
        withDedup.stateVersion = ctx.stateVersion;
        withDedup.hasAcceptedEvent = ctx.hasAcceptedEvent;
        withDedup.lastAcceptedEventTime = ctx.lastAcceptedEventTime;
        withDedup.instanceSequence = ctx.instanceSequence;
        withDedup.instances.putAll(ctx.instances);
        withDedup.counts.putAll(ctx.counts);
        for (int i = 0; i < dedupSize; i++) {
            String pk = r.readString();
            String id = r.readString();
            long t = r.readLong();
            withDedup.dedup.add(new DedupWindow.Key(pk, id), t);
        }

        if (!r.exhausted()) {
            throw new SnapshotException("SNAPSHOT_CORRUPTED", "trailing bytes: " + r.remaining());
        }
        return new Decoded(withDedup, ruleFp, configFp);
    }

    record Decoded(MutablePartitionContext context, byte[] ruleFingerprint, byte[] configFingerprint) {
    }

    private static byte statusByte(InstanceState.Status s) {
        return switch (s) {
            case CREATED -> 1;
            case RUNNING -> 2;
            case WAITING_EVENT -> 3;
            case MATCHED -> 4;
            case EXPIRED -> 5;
        };
    }

    private static InstanceState.Status statusOf(int b) throws SnapshotException {
        return switch (b) {
            case 1 -> InstanceState.Status.CREATED;
            case 2 -> InstanceState.Status.RUNNING;
            case 3 -> InstanceState.Status.WAITING_EVENT;
            case 4 -> InstanceState.Status.MATCHED;
            case 5 -> InstanceState.Status.EXPIRED;
            default -> throw new SnapshotException("SNAPSHOT_CORRUPTED", "bad status byte " + b);
        };
    }

    static void writeInt(ByteArrayOutputStream out, int v) {
        out.write(v & 0xFF);
        out.write((v >>> 8) & 0xFF);
        out.write((v >>> 16) & 0xFF);
        out.write((v >>> 24) & 0xFF);
    }

    static void writeLong(ByteArrayOutputStream out, long v) {
        for (int i = 0; i < 8; i++) {
            out.write((int) ((v >>> (8 * i)) & 0xFF));
        }
    }

    static void writeString(ByteArrayOutputStream out, String s) {
        byte[] b = s.getBytes(StandardCharsets.UTF_8);
        writeInt(out, b.length);
        out.writeBytes(b);
    }

    /** Bounds-checked little-endian reader. */
    static final class Reader {
        private final byte[] buf;
        private int pos;

        Reader(byte[] buf, int pos) {
            this.buf = buf;
            this.pos = pos;
        }

        int readByte() throws SnapshotException {
            need(1);
            return buf[pos++] & 0xFF;
        }

        int readInt() throws SnapshotException {
            need(4);
            int v = (buf[pos] & 0xFF)
                    | ((buf[pos + 1] & 0xFF) << 8)
                    | ((buf[pos + 2] & 0xFF) << 16)
                    | ((buf[pos + 3] & 0xFF) << 24);
            pos += 4;
            return v;
        }

        long readLong() throws SnapshotException {
            need(8);
            long v = 0;
            for (int i = 0; i < 8; i++) {
                v |= ((long) (buf[pos + i] & 0xFF)) << (8 * i);
            }
            pos += 8;
            return v;
        }

        byte[] readBytes(int n) throws SnapshotException {
            if (n < 0) {
                throw new SnapshotException("SNAPSHOT_CORRUPTED", "negative length");
            }
            need(n);
            byte[] out = Arrays.copyOfRange(buf, pos, pos + n);
            pos += n;
            return out;
        }

        String readString() throws SnapshotException {
            return new String(readBytes(readInt()), StandardCharsets.UTF_8);
        }

        boolean exhausted() {
            return pos == buf.length;
        }

        int remaining() {
            return buf.length - pos;
        }

        private void need(int n) throws SnapshotException {
            if (pos + n > buf.length) {
                throw new SnapshotException("SNAPSHOT_CORRUPTED",
                        "need " + n + " bytes at " + pos + " of " + buf.length);
            }
        }
    }

    /** Unused helper kept for symmetry with the writer. */
    static Deque<Long> newQueue() {
        return new ArrayDeque<>();
    }
}
