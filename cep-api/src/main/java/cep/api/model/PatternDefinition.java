package cep.api.model;

import java.util.List;

/** Structured rule body. JSON parsing lives outside the kernel. */
public sealed interface PatternDefinition {

    record Simple(String eventType, ConditionExpr where) implements PatternDefinition {
        public Simple {
            EventFields.requireText(eventType, "eventType", 64);
            if (eventType.indexOf('*') >= 0) {
                throw new IllegalArgumentException("E_EVENT_TYPE_WILDCARD");
            }
            if (where == null) {
                throw new IllegalArgumentException("E_CONDITION_REQUIRED");
            }
        }
    }

    record Count(String eventType, ConditionExpr where, long sizeMillis, int threshold)
            implements PatternDefinition {
        public Count {
            EventFields.requireText(eventType, "eventType", 64);
            if (eventType.indexOf('*') >= 0) {
                throw new IllegalArgumentException("E_EVENT_TYPE_WILDCARD");
            }
            if (where == null) {
                throw new IllegalArgumentException("E_CONDITION_REQUIRED");
            }
            if (sizeMillis <= 0) {
                throw new IllegalArgumentException("E_INVALID_WINDOW_SIZE");
            }
            if (threshold <= 0) {
                throw new IllegalArgumentException("E_INVALID_THRESHOLD");
            }
        }
    }

    record Sequence(List<Step> steps, SequenceMode mode, FieldPath groupByField)
            implements PatternDefinition {
        public Sequence {
            if (steps == null || steps.size() < 2 || steps.size() > 16) {
                throw new IllegalArgumentException("E_SEQUENCE_STEPS");
            }
            steps = List.copyOf(steps);
            if (mode == null) {
                throw new IllegalArgumentException("E_SEQUENCE_MODE");
            }
            java.util.HashSet<String> names = new java.util.HashSet<>();
            for (Step s : steps) {
                if (!names.add(s.name())) {
                    throw new IllegalArgumentException("E_DUPLICATE_STEP_NAME: " + s.name());
                }
            }
        }
    }

    /** One sequence step. {@code name} is the key used in MatchResult bindings. */
    record Step(String name, String eventType, ConditionExpr where) {
        public Step {
            EventFields.requireText(name, "stepName", 32);
            EventFields.requireText(eventType, "eventType", 64);
            if (eventType.indexOf('*') >= 0) {
                throw new IllegalArgumentException("E_EVENT_TYPE_WILDCARD");
            }
            if (where == null) {
                throw new IllegalArgumentException("E_CONDITION_REQUIRED");
            }
        }
    }

    enum SequenceMode {
        /** An unrelated event in the same group expires the instance. */
        STRICT,
        /** An unrelated event is ignored. */
        SKIP_UNMATCHED
    }

    enum TriggerMode {
        /** P1: fires only on the below-threshold -> at-or-above transition. */
        ON_TRANSITION,
        /** Not implemented in P1, rejected at compile time. */
        EACH_EVENT_ABOVE,
        /** Not implemented in P1, rejected at compile time. */
        ONCE_PER_WINDOW
    }
}
