package cep.core;

import cep.api.model.CepRule;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Map;

/** SHA-256 fingerprints for the rule set and the core config (spec 6.3.1). */
final class Fingerprints {

    private Fingerprints() {
    }

    static byte[] ruleSet(Collection<CepRule> rules) {
        List<CepRule> sorted = new ArrayList<>(rules);
        sorted.sort(Comparator.comparing(CepRule::ruleId).thenComparingInt(CepRule::version));
        ByteArrayOutputStream buf = new ByteArrayOutputStream(256);
        for (CepRule r : sorted) {
            writeStr(buf, r.ruleId());
            writeInt(buf, r.version());
            buf.writeBytes(hexToBytes(r.checksum()));
        }
        return sha256(buf.toByteArray());
    }

    static byte[] coreConfig(CoreConfig c) {
        ByteArrayOutputStream buf = new ByteArrayOutputStream(32);
        writeInt(buf, c.partitionId());
        writeInt(buf, c.dedupCapacity());
        writeInt(buf, c.maxInstancesPerRule());
        writeInt(buf, c.maxWindowEventsPerGroup());
        writeInt(buf, c.maxCountGroupsPerRule());
        return sha256(buf.toByteArray());
    }

    static void writeInt(ByteArrayOutputStream buf, int v) {
        buf.write(v & 0xFF);
        buf.write((v >>> 8) & 0xFF);
        buf.write((v >>> 16) & 0xFF);
        buf.write((v >>> 24) & 0xFF);
    }

    static void writeStr(ByteArrayOutputStream buf, String s) {
        byte[] b = s.getBytes(StandardCharsets.UTF_8);
        writeInt(buf, b.length);
        buf.writeBytes(b);
    }

    static byte[] hexToBytes(String hex) {
        int n = hex.length() / 2;
        byte[] out = new byte[n];
        for (int i = 0; i < n; i++) {
            out[i] = (byte) Integer.parseInt(hex.substring(i * 2, i * 2 + 2), 16);
        }
        return out;
    }

    static String bytesToHex(byte[] b) {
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

    /** Stable ordering helper for maps keyed by string. */
    static <V> List<Map.Entry<String, V>> sortedEntries(Map<String, V> map) {
        List<Map.Entry<String, V>> list = new ArrayList<>(map.entrySet());
        list.sort(Map.Entry.comparingByKey());
        return list;
    }
}
