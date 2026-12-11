package cep.api.model;

import java.util.List;

/** Condition AST. Immutable, bounded, and free of arithmetic operators. */
public sealed interface ConditionExpr {

    record Compare(FieldPath field, Operator op, LiteralValue value) implements ConditionExpr {
        public Compare {
            if (field == null || op == null || value == null) {
                throw new IllegalArgumentException("E_CONDITION_NULL_PART");
            }
        }
    }

    record And(List<ConditionExpr> children) implements ConditionExpr {
        public And {
            children = requireChildren(children);
        }
    }

    record Or(List<ConditionExpr> children) implements ConditionExpr {
        public Or {
            children = requireChildren(children);
        }
    }

    record Not(ConditionExpr inner) implements ConditionExpr {
        public Not {
            if (inner == null) {
                throw new IllegalArgumentException("E_CONDITION_NULL_PART");
            }
        }
    }

    record In(FieldPath field, List<LiteralValue> candidates) implements ConditionExpr {
        public In {
            if (field == null || candidates == null || candidates.isEmpty()
                    || candidates.size() > 1_000) {
                throw new IllegalArgumentException("E_IN_CANDIDATES");
            }
            candidates = List.copyOf(candidates);
            // Mixed literal kinds make the runtime result depend on short-circuit order,
            // so they are rejected at construction time rather than "defined" later.
            Class<?> kind = candidates.get(0).getClass();
            for (LiteralValue v : candidates) {
                if (v.getClass() != kind) {
                    throw new IllegalArgumentException("E_IN_MIXED_TYPES: "
                            + kind.getSimpleName() + " vs " + v.getClass().getSimpleName());
                }
            }
        }
    }

    /** Total node budget, checked by the compiler. */
    int MAX_NODES = 64;

    int MAX_CHILDREN = 16;

    private static List<ConditionExpr> requireChildren(List<ConditionExpr> children) {
        if (children == null || children.size() < 2 || children.size() > MAX_CHILDREN) {
            throw new IllegalArgumentException("E_CONDITION_CHILDREN");
        }
        for (ConditionExpr c : children) {
            if (c == null) {
                throw new IllegalArgumentException("E_CONDITION_NULL_PART");
            }
        }
        return List.copyOf(children);
    }

    /** Node count, for the {@link #MAX_NODES} budget. */
    static int size(ConditionExpr e) {
        return switch (e) {
            case Compare c -> 1;
            case Not n -> 1 + size(n.inner());
            case And a -> 1 + a.children().stream().mapToInt(ConditionExpr::size).sum();
            case Or o -> 1 + o.children().stream().mapToInt(ConditionExpr::size).sum();
            case In i -> 1;
        };
    }
}
