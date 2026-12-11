package cep.api.model;

import java.time.Duration;
import java.util.List;

/**
 * Factory entry points. Defaults live here and nowhere else: records take every
 * field explicitly, the compiler does not guess, and the builder does not either.
 */
public final class Rules {

    private Rules() {
    }

    public static PatternDefinition simple(String eventType, ConditionExpr where) {
        return new PatternDefinition.Simple(eventType, where);
    }

    public static PatternDefinition count(String eventType, ConditionExpr where,
                                          Duration size, int threshold) {
        return new PatternDefinition.Count(eventType, where, toMillisExact(size), threshold);
    }

    public static PatternDefinition count(String eventType, ConditionExpr where,
                                          long sizeMillis, int threshold) {
        return new PatternDefinition.Count(eventType, where, sizeMillis, threshold);
    }

    public static PatternDefinition sequence(List<PatternDefinition.Step> steps,
                                             PatternDefinition.SequenceMode mode,
                                             FieldPath groupByField) {
        return new PatternDefinition.Sequence(steps, mode, groupByField);
    }

    /**
     * Exact Duration to millis. {@code getSeconds() * 1000} must be checked on its
     * own: a plain multiply would overflow before {@code addExact} ever sees it.
     */
    static long toMillisExact(Duration size) {
        if (size == null) {
            throw new IllegalArgumentException("E_INVALID_WINDOW_SIZE: null");
        }
        if (size.isNegative() || size.isZero()) {
            throw new IllegalArgumentException("E_INVALID_WINDOW_SIZE: " + size);
        }
        if (size.getNano() % 1_000_000 != 0) {
            throw new IllegalArgumentException("E_INVALID_WINDOW_SIZE: not whole millis " + size);
        }
        try {
            return Math.addExact(Math.multiplyExact(size.getSeconds(), 1_000L),
                    size.getNano() / 1_000_000L);
        } catch (ArithmeticException e) {
            throw new IllegalArgumentException("E_INVALID_WINDOW_SIZE: overflow " + size);
        }
    }
}
