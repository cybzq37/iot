package cep.api.model;

import java.math.BigDecimal;

/**
 * Literal values inside conditions. Scalars only, no null literal:
 * spec 3.3 defines "missing or null -> false", so a null literal has no
 * consistent meaning and is not modelled.
 */
public sealed interface LiteralValue {

    record Str(String value) implements LiteralValue {
        public Str {
            if (value == null) {
                throw new IllegalArgumentException("E_LITERAL_NULL_STRING");
            }
        }
    }

    record Bool(boolean value) implements LiteralValue {
    }

    record Num(BigDecimal value) implements LiteralValue {
        public Num {
            if (value == null) {
                throw new IllegalArgumentException("E_LITERAL_NULL_NUMBER");
            }
            if (value.precision() > 18) {
                throw new IllegalArgumentException("E_LITERAL_PRECISION: " + value.precision());
            }
            if (Math.abs(value.scale()) > 6) {
                throw new IllegalArgumentException("E_LITERAL_SCALE: " + value.scale());
            }
        }
    }
}
