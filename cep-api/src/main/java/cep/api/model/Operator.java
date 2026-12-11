package cep.api.model;

/**
 * Comparison operators. {@code IN} / {@code NOT_IN} are deliberately absent:
 * they are expressed by {@link ConditionExpr.In} and {@link ConditionExpr.Not},
 * so there is exactly one evaluation path for each.
 */
public enum Operator {
    EQ, NE, GT, GE, LT, LE
}
