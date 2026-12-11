package cep.runtime;

import cep.api.exception.CompileException;
import cep.api.exception.RuleInUseException;
import cep.api.exception.SnapshotException;
import cep.api.model.CepError;
import cep.api.model.CepRule;
import cep.api.model.Effect;
import cep.api.model.EngineStatus;
import cep.api.model.Event;
import cep.api.model.InstanceSignal;
import cep.api.model.NormalizedEvent;
import cep.api.model.PartitionSnapshot;
import cep.api.model.ProcessResult;
import cep.api.spi.CepEngine;
import cep.api.spi.ResultSink;
import cep.core.CoreConfig;
import cep.core.PartitionProcessor;
import cep.core.PartitionProcessors;
import cep.core.PartitionStats;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Embedded engine: no threads, no queues, no external I/O.
 *
 * <p>Single-writer contract: {@code offer} / {@code tick} / {@code registerRule} /
 * {@code unregisterRule} / {@code snapshot} / {@code restore} must not be called
 * concurrently, and the sink must not re-enter the engine. The guard below is a
 * debug aid, not a concurrency guarantee.
 */
public final class CepEngineImpl implements CepEngine {

    private final Map<String, CepRule> rules = new LinkedHashMap<>();
    private final ResultSink sink;
    private final CoreConfig config;

    private final AtomicReference<Thread> inFlight = new AtomicReference<>();
    private volatile EngineStatus.Lifecycle lifecycle = EngineStatus.Lifecycle.NEW;

    private PartitionProcessor processor;

    private long badAttributeRejected;
    private long sinkErrorSuppressed;
    private long missingField;

    CepEngineImpl(List<CepRule> rules, ResultSink sink, int partitionId, int dedupCapacity,
                  int maxInstancesPerRule, int maxWindowEventsPerGroup, int maxCountGroupsPerRule) {
        this.sink = sink;
        this.config = new CoreConfig(partitionId, dedupCapacity, maxInstancesPerRule,
                maxWindowEventsPerGroup, maxCountGroupsPerRule);
        for (CepRule rule : rules) {
            if (this.rules.putIfAbsent(rule.ruleId(), rule) != null) {
                throw new IllegalArgumentException("E_RULE_VERSION_IMMUTABLE: " + rule.ruleId());
            }
        }
    }

    @Override
    public void start() {
        enter();
        try {
            if (lifecycle == EngineStatus.Lifecycle.RUNNING) {
                return;
            }
            if (processor == null) {
                processor = PartitionProcessors.create(new ArrayList<>(rules.values()), config);
            }
            lifecycle = EngineStatus.Lifecycle.RUNNING;
        } finally {
            exit();
        }
    }

    @Override
    public void stop(Duration drainTimeout) {
        enter();
        try {
            lifecycle = EngineStatus.Lifecycle.STOPPED;
        } finally {
            exit();
        }
    }

    @Override
    public void registerRule(CepRule rule) throws CompileException {
        enter();
        try {
            if (processor != null) {
                throw new CompileException("E_RULE_REGISTRATION_CLOSED",
                        "registerRule is only allowed before start()");
            }
            if (rules.containsKey(rule.ruleId())) {
                throw new CompileException("E_RULE_VERSION_IMMUTABLE",
                        "rule " + rule.ruleId() + " already registered");
            }
            rules.put(rule.ruleId(), rule);
        } finally {
            exit();
        }
    }

    @Override
    public void unregisterRule(String ruleId) throws RuleInUseException {
        enter();
        try {
            if (processor != null) {
                processor.unregisterRule(ruleId);
            }
            rules.remove(ruleId);
        } finally {
            exit();
        }
    }

    @Override
    public OfferResult offer(Event event) {
        enter();
        try {
            if (lifecycle != EngineStatus.Lifecycle.RUNNING) {
                return OfferResult.REJECTED_GATE;
            }
            NormalizedEvent normalized;
            try {
                normalized = NormalizedEvent.of(event);
            } catch (IllegalArgumentException e) {
                badAttributeRejected++;
                deliverError(CepError.of(CepError.Code.BAD_ATTRIBUTE, e.getMessage(),
                        event == null ? 0L : event.eventTime()));
                return OfferResult.REJECTED_BAD_ATTRIBUTE;
            }

            ProcessResult result = processor.process(new InstanceSignal.EventArrived(normalized), 0L);

            for (CepError error : result.errors()) {
                deliverError(error);
            }
            for (Effect effect : result.effects()) {
                deliverEffect(effect);
            }
            return result.outcome() == ProcessResult.Outcome.REJECTED
                    ? OfferResult.REJECTED_OUT_OF_ORDER
                    : OfferResult.ACCEPTED;
        } finally {
            exit();
        }
    }

    private void deliverEffect(Effect effect) {
        if (effect instanceof Effect.EmitMatch m) {
            try {
                sink.onMatch(m.result());
            } catch (Exception e) {
                deliverError(CepError.of(CepError.Code.SINK_ERROR, e.toString(),
                        m.result().matchedAt()));
            }
        }
    }

    private void deliverError(CepError error) {
        try {
            sink.onError(error);
        } catch (Throwable t) {
            sinkErrorSuppressed++;
        }
    }

    @Override
    public void tick(long nowEpochMillis) {
        // no-op in P1
    }

    @Override
    public EngineStatus status() {
        PartitionStats s = processor == null
                ? new PartitionStats(0, 0, 0, 0, 0, 0, 0)
                : processor.stats();
        return new EngineStatus(lifecycle, 1, s.instances(), s.countGroups(), s.pendingTimers(),
                s.acceptedEvents(), s.duplicateDropped(), s.outOfOrderRejected(),
                badAttributeRejected, 0L, sinkErrorSuppressed,
                missingField, s.stateVersion());
    }

    @Override
    public PartitionSnapshot snapshot() throws SnapshotException {
        enter();
        try {
            if (processor == null) {
                processor = PartitionProcessors.create(new ArrayList<>(rules.values()), config);
            }
            return processor.snapshot();
        } finally {
            exit();
        }
    }

    @Override
    public void restore(PartitionSnapshot snapshot) throws SnapshotException {
        enter();
        try {
            if (processor == null) {
                processor = PartitionProcessors.create(new ArrayList<>(rules.values()), config);
            }
            processor.restore(snapshot);
        } finally {
            exit();
        }
    }

    private void enter() {
        Thread current = Thread.currentThread();
        if (!inFlight.compareAndSet(null, current)) {
            throw new IllegalStateException("E_CONCURRENT_ACCESS: engine is single-writer");
        }
    }

    private void exit() {
        inFlight.set(null);
    }
}
