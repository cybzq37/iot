package cep.api.model;

/** Base-field validation for events (spec 3.1.1). Package-private. */
final class EventFields {

    private EventFields() {
    }

    static void validate(String eventId, String eventType, String partitionKey) {
        requireText(eventId, "eventId", 128);
        requireText(eventType, "eventType", 64);
        requireText(partitionKey, "partitionKey", 128);
        if (eventType.indexOf('*') >= 0) {
            throw new IllegalArgumentException("E_EVENT_TYPE_WILDCARD");
        }
    }

    static void requireText(String v, String name, int maxUtf8) {
        if (v == null || v.isEmpty()) {
            throw new IllegalArgumentException("E_" + name + "_EMPTY");
        }
        if (Immutables.utf8Len(v) > maxUtf8) {
            throw new IllegalArgumentException("E_" + name + "_TOO_LONG");
        }
    }
}
