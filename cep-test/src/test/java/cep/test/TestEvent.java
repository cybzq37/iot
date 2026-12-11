package cep.test;

import cep.api.model.Event;

import java.util.Map;

record TestEvent(String eventId, String eventType, String partitionKey, long eventTime,
                 Map<String, Object> attributes) implements Event {
}
