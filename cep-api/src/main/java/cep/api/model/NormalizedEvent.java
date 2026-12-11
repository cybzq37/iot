package cep.api.model;

import java.util.Map;

/**
 * Immutable, validated event. This is the only event type the kernel computes on.
 *
 * <p>Validation happens in the compact constructor, not only in {@link #of(Event)}:
 * this is a public record, so any caller can construct it directly and a
 * factory-only check would be trivially bypassable (spec 3.9.1).
 */
public record NormalizedEvent(
        String eventId,
        String eventType,
        String partitionKey,
        long eventTime,
        Map<String, Object> attributes) {

    public NormalizedEvent {
        EventFields.validate(eventId, eventType, partitionKey);
        attributes = Immutables.copyAttributes(attributes);
    }

    public static NormalizedEvent of(Event e) {
        return new NormalizedEvent(e.eventId(), e.eventType(), e.partitionKey(),
                e.eventTime(), e.attributes());
    }

    /** Raw (pre-normalization) attribute map, used only by the condition evaluator. */
    public Object raw(String key) {
        return attributes.get(key);
    }
}
