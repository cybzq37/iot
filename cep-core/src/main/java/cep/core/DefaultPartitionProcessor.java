package cep.core;

import cep.api.exception.RuleInUseException;
import cep.api.exception.SnapshotException;
import cep.api.model.CepError;
import cep.api.model.CepRule;
import cep.api.model.InstanceSignal;
import cep.api.model.NormalizedEvent;
import cep.api.model.PartitionSnapshot;
import cep.api.model.ProcessResult;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Single-partition kernel. Package-private: created through {@link PartitionProcessors}.
 *
 * <p>Scope of this milestone (spec 8.1.1 step 1): input gate, de-duplication, the
 * non-decreasing event-time check, and a deterministic snapshot. The three matchers
 * land in step 2 and plug into {@link #evaluate} without changing this class shape.
 */
final class DefaultPartitionProcessor implements PartitionProcessor {

    private final CoreConfig config;
    private final Map<String, CepRule> rules = new LinkedHashMap<>();
    private final PartitionCodec codec;
    private final MutablePartitionContext ctx;

    private byte[] ruleFingerprint;
    private byte[] configFingerprint;
    private boolean registrationClosed;

    private long acceptedEvents;
    private long duplicateDropped;
    private long outOfOrderRejected;

    DefaultPartitionProcessor(List<CepRule> rules, CoreConfig config) {
        this.config = config;
        this.codec = new PartitionCodec(config.maxWindowEventsPerGroup());
        this.ctx = new MutablePartitionContext(config.partitionId(), config.dedupCapacity());
        for (CepRule rule : rules) {
            if (this.rules.putIfAbsent(rule.ruleId(), rule) != null) {
                throw new IllegalArgumentException("E_RULE_VERSION_IMMUTABLE: " + rule.ruleId());
            }
        }
        this.ruleFingerprint = Fingerprints.ruleSet(this.rules.values());
        this.configFingerprint = Fingerprints.coreConfig(config);
    }

    @Override
    public ProcessResult process(InstanceSignal signal, long processingTime) {
        if (!(signal instanceof InstanceSignal.EventArrived arrived)) {
            return ProcessResult.none("unsupported-signal");
        }
        NormalizedEvent event = arrived.event();

        DedupWindow.Key dedupKey = new DedupWindow.Key(event.partitionKey(), event.eventId());
        if (ctx.dedup.contains(dedupKey)) {
            duplicateDropped++;
            return new ProcessResult(List.of(),
                    List.of(new CepError(CepError.Code.DUPLICATE_DROPPED, null, 0,
                            event.partitionKey(), null, event.eventId(), event.eventTime())),
                    ProcessResult.Outcome.NOT_MATCHED, "duplicate");
        }

        if (ctx.hasAcceptedEvent && event.eventTime() < ctx.lastAcceptedEventTime) {
            outOfOrderRejected++;
            return new ProcessResult(List.of(),
                    List.of(new CepError(CepError.Code.OUT_OF_ORDER_REJECTED, null, 0,
                            event.partitionKey(), null,
                            event.eventTime() + " < " + ctx.lastAcceptedEventTime,
                            event.eventTime())),
                    ProcessResult.Outcome.REJECTED, "out-of-order");
        }

        ctx.dedup.add(dedupKey, event.eventTime());
        ctx.hasAcceptedEvent = true;
        ctx.lastAcceptedEventTime = event.eventTime();
        ctx.stateVersion++;
        acceptedEvents++;

        return evaluate(event, processingTime);
    }

    /**
     * Step 1: no matchers yet. This is the single extension point for
     * SIMPLE / COUNT / SEQUENCE; each will return its own effects and errors here.
     */
    private ProcessResult evaluate(NormalizedEvent event, long processingTime) {
        return ProcessResult.none("no-matcher");
    }

    @Override
    public void advanceWatermark(long nowEpochMillis) {
        // no-op in P1: no watermark, no timers, no window close.
    }

    @Override
    public void unregisterRule(String ruleId) throws RuleInUseException {
        if (!rules.containsKey(ruleId)) {
            return;
        }
        if (registrationClosed) {
            throw new IllegalStateException("E_RULE_REGISTRATION_CLOSED");
        }
        int live = ctx.countInstancesOf(ruleId);
        if (live > 0) {
            throw new RuleInUseException(ruleId, live + " active instances");
        }
        int groups = ctx.countGroupsOf(ruleId);
        if (groups > 0) {
            throw new RuleInUseException(ruleId, groups + " count groups");
        }
        rules.remove(ruleId);
        ruleFingerprint = Fingerprints.ruleSet(rules.values());
    }

    @Override
    public void closeRegistration() {
        registrationClosed = true;
    }

    @Override
    public PartitionSnapshot snapshot() throws SnapshotException {
        return new PartitionSnapshot(PartitionCodec.FORMAT_VERSION, config.partitionId(),
                codec.encode(ctx, ruleFingerprint, configFingerprint));
    }

    @Override
    public void restore(PartitionSnapshot snapshot) throws SnapshotException {
        if (snapshot.partitionId() != config.partitionId()) {
            throw new SnapshotException("SNAPSHOT_CORRUPTED",
                    "snapshot partition " + snapshot.partitionId() + " != " + config.partitionId());
        }
        PartitionCodec.Decoded decoded = codec.decode(snapshot.data(), config.partitionId());

        if (!java.util.Arrays.equals(decoded.configFingerprint(), configFingerprint)) {
            throw new SnapshotException("SNAPSHOT_CORRUPTED",
                    "coreConfigFingerprint mismatch: snapshot was taken with a different config");
        }
        if (!java.util.Arrays.equals(decoded.ruleFingerprint(), ruleFingerprint)) {
            throw new SnapshotException("RULE_MISSING_ON_RESTORE",
                    "ruleSetFingerprint mismatch: register the exact same rule set first");
        }

        // Build fully, verify, then swap: never mutate the live context in place.
        MutablePartitionContext restored = decoded.context();
        List<String> problems = new ArrayList<>();
        for (Map.Entry<String, cep.api.model.InstanceState> e : restored.instances.entrySet()) {
            if (!rules.containsKey(e.getValue().ruleId())) {
                problems.add("instance " + e.getKey() + " references unknown rule");
            }
        }
        if (!problems.isEmpty()) {
            throw new SnapshotException("RULE_MISSING_ON_RESTORE", String.join("; ", problems));
        }

        ctx.instances.clear();
        ctx.instances.putAll(restored.instances);
        ctx.counts.clear();
        ctx.counts.putAll(restored.counts);
        ctx.dedup = restored.dedup;
        ctx.copyScalarsFrom(restored);
        closeRegistration();
    }

    @Override
    public PartitionStats stats() {
        return new PartitionStats(acceptedEvents, duplicateDropped, outOfOrderRejected,
                ctx.stateVersion, ctx.instances.size(), ctx.counts.size(), 0);
    }

    CoreConfig config() {
        return config;
    }
}
