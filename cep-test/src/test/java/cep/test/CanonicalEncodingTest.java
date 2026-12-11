package cep.test;

import cep.api.model.CepRule;
import cep.api.model.ConditionExpr;
import cep.api.model.FieldPath;
import cep.api.model.LiteralValue;
import cep.api.model.Operator;
import cep.api.model.PatternDefinition;
import cep.api.model.Rules;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Rules must hash identically for semantically identical definitions, and must be
 * rejected at construction time when they cannot be evaluated unambiguously.
 */
class CanonicalEncodingTest {

    private static CepRule rule(String id, LiteralValue value) {
        return new CepRule(id, 1, new PatternDefinition.Simple("temperature",
                new ConditionExpr.Compare(FieldPath.of("temperature"), Operator.GT, value)));
    }

    @Test
    void trailingZerosDoNotChangeTheChecksum() {
        assertEquals(rule("r", new LiteralValue.Num(new BigDecimal("80"))).checksum(),
                rule("r", new LiteralValue.Num(new BigDecimal("80.0"))).checksum());
    }

    @Test
    void zeroHasExactlyOneRepresentation() {
        assertEquals(rule("r", new LiteralValue.Num(BigDecimal.ZERO)).checksum(),
                rule("r", new LiteralValue.Num(new BigDecimal("0.000"))).checksum());
    }

    @Test
    void negativeAndNegativeScaleValuesAreStable() {
        String negative = rule("r", new LiteralValue.Num(new BigDecimal("-12.3"))).checksum();
        assertEquals(negative, rule("r", new LiteralValue.Num(new BigDecimal("-12.30"))).checksum());

        String negativeScale = rule("r", new LiteralValue.Num(new BigDecimal("1E+3"))).checksum();
        assertEquals(negativeScale, rule("r", new LiteralValue.Num(new BigDecimal("1000"))).checksum());
    }

    @Test
    void differentValuesProduceDifferentChecksums() {
        assertNotEquals(rule("r", new LiteralValue.Num(new BigDecimal("80"))).checksum(),
                rule("r", new LiteralValue.Num(new BigDecimal("81"))).checksum());
    }

    @Test
    void changingTheConditionChangesTheChecksum() {
        assertNotEquals(rule("r", new LiteralValue.Num(new BigDecimal("80"))).checksum(),
                new CepRule("r", 1, new PatternDefinition.Simple("temperature",
                        new ConditionExpr.Compare(FieldPath.of("temperature"), Operator.LT,
                                new LiteralValue.Num(new BigDecimal("80"))))).checksum());
    }

    @Test
    void inCandidatesMustShareOneType() {
        assertThrows(IllegalArgumentException.class, () -> new ConditionExpr.In(
                FieldPath.of("temperature"),
                List.of(new LiteralValue.Num(BigDecimal.ONE), new LiteralValue.Str("x"))));
    }

    @Test
    void durationIsConvertedWithCheckedArithmetic() {
        PatternDefinition ok = Rules.count("temperature", alwaysTrue(), Duration.ofSeconds(60), 3);
        assertEquals(60_000L, ((PatternDefinition.Count) ok).sizeMillis());

        assertThrows(IllegalArgumentException.class,
                () -> Rules.count("temperature", alwaysTrue(), Duration.ofSeconds(Long.MAX_VALUE), 3));
        assertThrows(IllegalArgumentException.class,
                () -> Rules.count("temperature", alwaysTrue(), Duration.ofNanos(1_500_000), 3));
        assertThrows(IllegalArgumentException.class,
                () -> Rules.count("temperature", alwaysTrue(), Duration.ZERO, 3));
    }

    private static ConditionExpr alwaysTrue() {
        return new ConditionExpr.Compare(FieldPath.of("temperature"), Operator.GE,
                new LiteralValue.Num(BigDecimal.ZERO));
    }
}
