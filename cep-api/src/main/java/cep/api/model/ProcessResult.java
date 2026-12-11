package cep.api.model;

import java.util.List;

/**
 * Result of processing one signal. Both {@code effects} and {@code errors} are
 * immutable and ordered; the runtime delivers all errors first, then all effects.
 */
public record ProcessResult(
        List<Effect> effects,
        List<CepError> errors,
        Outcome outcome,
        String reason) {

    public enum Outcome {
        NOT_MATCHED, ADVANCED, MATCHED, INSTANCE_CREATED, INSTANCE_CLOSED, REJECTED
    }

    public ProcessResult {
        effects = List.copyOf(effects);
        errors = List.copyOf(errors);
        if (outcome == null) {
            throw new IllegalArgumentException("E_OUTCOME_NULL");
        }
    }

    public static ProcessResult none(String reason) {
        return new ProcessResult(List.of(), List.of(), Outcome.NOT_MATCHED, reason);
    }

    public boolean hasErrors() {
        return !errors.isEmpty();
    }
}
