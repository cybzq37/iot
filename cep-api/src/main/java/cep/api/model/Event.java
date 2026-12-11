package cep.api.model;

import java.util.Map;

/**
 * Raw input event. Implementations are treated as read-only by the kernel;
 * the kernel only consumes it through {@link NormalizedEvent#of(Event)}.
 */
public interface Event {

    String eventId();

    String eventType();

    String partitionKey();

    /** Unix epoch millis. */
    long eventTime();

    Map<String, Object> attributes();
}
