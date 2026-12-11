package cep.api.model;

import java.io.ByteArrayOutputStream;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;

/**
 * Deterministic, cross-JVM canonical encoding of a rule definition (spec 6.3.1).
 *
 * <p>Explicit type tags instead of {@code enum.ordinal()}: reordering an enum must
 * never silently change a checksum. {@code AND}/{@code OR} children keep their order
 * because short-circuit semantics depend on it. Numbers are encoded as
 * {@code scale + unscaled bytes}, not as {@code toString()}, so {@code 80} and
 * {@code 80.0} hash identically.
 */
final class RuleCanonicalEncoder {

    private RuleCanonicalEncoder() {
    }

    static String checksum(PatternDefinition d) {
        return hex(sha256(encode(d)));
    }

    static byte[] encode(PatternDefinition d) {
        Out out = new Out();
        switch (d) {
            case PatternDefinition.Simple s -> {
                out.u8(1).str(s.eventType());
                condition(out, s.where());
            }
            case PatternDefinition.Count c -> {
                out.u8(2).str(c.eventType());
                condition(out, c.where());
                out.u64(c.sizeMillis());
                out.u32(c.threshold());
            }
            case PatternDefinition.Sequence s -> {
                out.u8(3).u32(s.steps().size());
                for (PatternDefinition.Step step : s.steps()) {
                    out.str(step.name()).str(step.eventType());
                    condition(out, step.where());
                }
                out.u8(s.mode() == PatternDefinition.SequenceMode.STRICT ? 1 : 2);
                if (s.groupByField() == null) {
                    out.u8(0);
                } else {
                    out.u8(1).u32(s.groupByField().segments().size());
                    for (String seg : s.groupByField().segments()) {
                        out.str(seg);
                    }
                }
            }
        }
        return out.bytes();
    }

    private static void condition(Out out, ConditionExpr e) {
        switch (e) {
            case ConditionExpr.Compare c -> {
                out.u8(1);
                path(out, c.field());
                out.u8(opTag(c.op()));
                literal(out, c.value());
            }
            case ConditionExpr.And a -> {
                out.u8(2).u32(a.children().size());
                a.children().forEach(child -> condition(out, child));
            }
            case ConditionExpr.Or o -> {
                out.u8(3).u32(o.children().size());
                o.children().forEach(child -> condition(out, child));
            }
            case ConditionExpr.Not n -> {
                out.u8(4);
                condition(out, n.inner());
            }
            case ConditionExpr.In i -> {
                out.u8(5);
                path(out, i.field());
                out.u32(i.candidates().size());
                i.candidates().forEach(cand -> literal(out, cand));
            }
        }
    }

    private static void path(Out out, FieldPath p) {
        out.u32(p.segments().size());
        for (String seg : p.segments()) {
            out.str(seg);
        }
    }

    private static void literal(Out out, LiteralValue v) {
        switch (v) {
            case LiteralValue.Str s -> out.u8(1).str(s.value());
            case LiteralValue.Bool b -> out.u8(2).u8(b.value() ? 1 : 0);
            case LiteralValue.Num n -> {
                out.u8(3);
                BigDecimal d = normalize(n.value());
                out.i32(d.scale());                                  // signed: scale may be negative
                out.uvarint(zigzag(d.unscaledValue().longValueExact())); // precision <= 18, fits
            }
        }
    }

    private static int opTag(Operator op) {
        return switch (op) {
            case EQ -> 1;
            case NE -> 2;
            case GT -> 3;
            case GE -> 4;
            case LT -> 5;
            case LE -> 6;
        };
    }

    /**
     * One canonical form per numeric value: {@code 80} and {@code 80.0} must hash
     * identically, and zero has exactly one representation.
     */
    static BigDecimal normalize(BigDecimal v) {
        if (v.signum() == 0) {
            return BigDecimal.ZERO;
        }
        return v.stripTrailingZeros();
    }

    static long zigzag(long v) {
        return (v << 1) ^ (v >> 63);
    }

    static String hex(byte[] b) {
        StringBuilder sb = new StringBuilder(b.length * 2);
        for (byte x : b) {
            sb.append(Character.forDigit((x >> 4) & 0xF, 16));
            sb.append(Character.forDigit(x & 0xF, 16));
        }
        return sb.toString();
    }

    static byte[] sha256(byte[] input) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(input);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    /** Little-endian writer. */
    static final class Out {
        private final ByteArrayOutputStream buf = new ByteArrayOutputStream(64);

        Out u8(int v) {
            buf.write(v & 0xFF);
            return this;
        }

        Out i32(int v) {
            buf.write(v & 0xFF);
            buf.write((v >>> 8) & 0xFF);
            buf.write((v >>> 16) & 0xFF);
            buf.write((v >>> 24) & 0xFF);
            return this;
        }

        /** Unsigned LEB128, shortest form only. */
        Out uvarint(long v) {
            while ((v & ~0x7FL) != 0) {
                buf.write((int) ((v & 0x7F) | 0x80));
                v >>>= 7;
            }
            buf.write((int) v);
            return this;
        }

        Out u32(int v) {
            buf.write(v & 0xFF);
            buf.write((v >>> 8) & 0xFF);
            buf.write((v >>> 16) & 0xFF);
            buf.write((v >>> 24) & 0xFF);
            return this;
        }

        Out u64(long v) {
            for (int i = 0; i < 8; i++) {
                buf.write((int) ((v >>> (8 * i)) & 0xFF));
            }
            return this;
        }

        Out raw(byte[] b) {
            buf.write(b, 0, b.length);
            return this;
        }

        Out str(String s) {
            byte[] b = s.getBytes(StandardCharsets.UTF_8);
            u32(b.length);
            return raw(b);
        }

        byte[] bytes() {
            return buf.toByteArray();
        }
    }
}
