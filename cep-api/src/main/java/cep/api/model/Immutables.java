package cep.api.model;

import java.math.BigDecimal;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Defensive-copy helper. Package-private on purpose: it lives in {@code cep-api}
 * because {@link NormalizedEvent} and {@link MatchResult} need it, and putting it
 * in {@code cep-core} would make {@code cep-api} depend on {@code cep-core}.
 *
 * <p>Rules (spec 3.2 / 3.2.1 / 3.9):
 * <ul>
 *   <li>recursive copy of Map/List, null values preserved, null keys rejected</li>
 *   <li>cycle detection uses the current recursion path, NOT a global visited set</li>
 *   <li>scalar type whitelist, NaN/Infinity rejected, Float via Float.toString</li>
 *   <li>bounded: attrs <= 200, list <= 1000, depth <= 3, string <= 4096, total <= 32KB</li>
 * </ul>
 */
final class Immutables {

    static final int MAX_ATTRS = 200;
    static final int MAX_LIST = 1_000;
    static final int MAX_DEPTH = 3;
    static final int MAX_STRING = 4_096;
    static final int MAX_BIGDECIMAL_PRECISION = 18;
    static final int MAX_BIGDECIMAL_SCALE = 6;
    static final int MAX_TOTAL_BYTES = 32 * 1024;

    private Immutables() {
    }

    static Map<String, Object> copyAttributes(Map<String, Object> src) {
        if (src == null) {
            return Map.of();
        }
        if (src.size() > MAX_ATTRS) {
            throw new IllegalArgumentException("E_ATTR_TOO_MANY: " + src.size());
        }
        Ctx ctx = new Ctx();
        Deque<Object> path = new ArrayDeque<>();
        Map<String, Object> out = copyMap(src, 1, path, ctx);
        if (ctx.bytes > MAX_TOTAL_BYTES) {
            throw new IllegalArgumentException("E_ATTR_TOO_LARGE: " + ctx.bytes);
        }
        return out;
    }

    private static Map<String, Object> copyMap(Map<?, ?> src, int depth, Deque<Object> path, Ctx ctx) {
        if (depth > MAX_DEPTH) {
            throw new IllegalArgumentException("E_ATTR_TOO_DEEP: " + depth);
        }
        if (path.contains(src)) {
            throw new IllegalArgumentException("E_ATTR_CYCLE");
        }
        path.push(src);
        try {
            Map<String, Object> out = new LinkedHashMap<>(Math.max(4, src.size() * 2));
            for (Map.Entry<?, ?> e : src.entrySet()) {
                Object k = e.getKey();
                if (!(k instanceof String key) || key.isEmpty()) {
                    throw new IllegalArgumentException("E_ATTR_KEY: key must be a non-empty String");
                }
                if (key.length() > 64) {
                    throw new IllegalArgumentException("E_ATTR_KEY_TOO_LONG: " + key);
                }
                ctx.bytes += utf8Len(key) + 4 + 1;
                out.put(key, copyValue(e.getValue(), depth, path, ctx));
            }
            return Collections.unmodifiableMap(out);
        } finally {
            path.pop();
        }
    }

    private static List<Object> copyList(List<?> src, int depth, Deque<Object> path, Ctx ctx) {
        if (depth > MAX_DEPTH) {
            throw new IllegalArgumentException("E_ATTR_TOO_DEEP: " + depth);
        }
        if (src.size() > MAX_LIST) {
            throw new IllegalArgumentException("E_ATTR_LIST_TOO_LONG: " + src.size());
        }
        if (path.contains(src)) {
            throw new IllegalArgumentException("E_ATTR_CYCLE");
        }
        path.push(src);
        try {
            List<Object> out = new ArrayList<>(src.size());
            for (Object v : src) {
                out.add(copyValue(v, depth, path, ctx));
            }
            return Collections.unmodifiableList(out);
        } finally {
            path.pop();
        }
    }

    private static Object copyValue(Object v, int depth, Deque<Object> path, Ctx ctx) {
        if (v == null) {
            ctx.bytes += 1;
            return null;
        }
        if (v instanceof String s) {
            if (s.length() > MAX_STRING) {
                throw new IllegalArgumentException("E_ATTR_STRING_TOO_LONG: " + s.length());
            }
            ctx.bytes += 4 + utf8Len(s);
            return s;
        }
        if (v instanceof Boolean b) {
            ctx.bytes += 2;
            return b;
        }
        if (v instanceof Double || v instanceof Float) {
            double d = ((Number) v).doubleValue();
            if (Double.isNaN(d) || Double.isInfinite(d)) {
                throw new IllegalArgumentException("E_ATTR_NON_FINITE");
            }
            BigDecimal bd = (v instanceof Float f)
                    ? new BigDecimal(Float.toString(f))
                    : BigDecimal.valueOf(d);
            return copyDecimal(bd, ctx);
        }
        if (v instanceof BigDecimal bd) {
            return copyDecimal(bd, ctx);
        }
        if (v instanceof Integer || v instanceof Long || v instanceof Short || v instanceof Byte) {
            return copyDecimal(BigDecimal.valueOf(((Number) v).longValue()), ctx);
        }
        if (v instanceof Map<?, ?> m) {
            return copyMap(m, depth + 1, path, ctx);
        }
        if (v instanceof List<?> l) {
            return copyList(l, depth + 1, path, ctx);
        }
        throw new IllegalArgumentException("E_ATTR_TYPE: " + v.getClass().getName());
    }

    private static BigDecimal copyDecimal(BigDecimal bd, Ctx ctx) {
        if (bd.precision() > MAX_BIGDECIMAL_PRECISION) {
            throw new IllegalArgumentException("E_ATTR_PRECISION: " + bd.precision());
        }
        if (Math.abs(bd.scale()) > MAX_BIGDECIMAL_SCALE) {
            throw new IllegalArgumentException("E_ATTR_SCALE: " + bd.scale());
        }
        ctx.bytes += 8;
        return bd;
    }

    static int utf8Len(String s) {
        int n = 0;
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c < 0x80) {
                n += 1;
            } else if (c < 0x800) {
                n += 2;
            } else if (Character.isHighSurrogate(c) && i + 1 < s.length()
                    && Character.isLowSurrogate(s.charAt(i + 1))) {
                n += 4;
                i++;
            } else {
                n += 3;
            }
        }
        return n;
    }

    /** Mutable byte-accounting box. */
    private static final class Ctx {
        int bytes;
    }

    /** Kept for tests: identity-based helper used nowhere else. */
    static <T> IdentityHashMap<T, Boolean> newIdentitySet() {
        return new IdentityHashMap<>();
    }
}
