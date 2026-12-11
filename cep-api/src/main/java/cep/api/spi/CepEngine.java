package cep.api.spi;

import cep.api.exception.CompileException;
import cep.api.exception.RuleInUseException;
import cep.api.exception.SnapshotException;
import cep.api.model.CepRule;
import cep.api.model.EngineStatus;
import cep.api.model.Event;
import cep.api.model.PartitionSnapshot;

import java.time.Duration;

/**
 * The only user-facing entry point. Not thread safe: the caller serializes all
 * calls, and {@code ResultSink} callbacks must not re-enter this engine.
 */
public interface CepEngine {

    void start();

    void stop(Duration drainTimeout);

    void registerRule(CepRule rule) throws CompileException;

    void unregisterRule(String ruleId) throws RuleInUseException;

    OfferResult offer(Event event);

    void tick(long nowEpochMillis);

    EngineStatus status();

    PartitionSnapshot snapshot() throws SnapshotException;

    void restore(PartitionSnapshot snapshot) throws SnapshotException;

    enum OfferResult {
        ACCEPTED,
        REJECTED_OUT_OF_ORDER,
        REJECTED_BAD_ATTRIBUTE,
        REJECTED_GATE
    }
}
