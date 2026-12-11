package cep.api.model;

import java.util.List;

/** Attribute path such as {@code temperature} or {@code device.location.zone}. Depth 1..3. */
public record FieldPath(List<String> segments) {

    public FieldPath {
        if (segments == null || segments.isEmpty() || segments.size() > 3) {
            throw new IllegalArgumentException("E_FIELD_PATH_DEPTH");
        }
        for (String seg : segments) {
            if (seg == null || seg.isEmpty() || seg.length() > 64) {
                throw new IllegalArgumentException("E_FIELD_PATH_SEGMENT");
            }
        }
        segments = List.copyOf(segments);
    }

    public static FieldPath of(String dotted) {
        return new FieldPath(List.of(dotted.split("\\.")));
    }

    public String dotted() {
        return String.join(".", segments);
    }

    @Override
    public String toString() {
        return dotted();
    }
}
