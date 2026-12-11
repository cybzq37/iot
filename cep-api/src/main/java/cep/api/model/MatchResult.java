package cep.api.model;

import java.util.Map;

/** What a rule produced. {@code bindings} is immutable; the sink cannot mutate it. */
public record MatchResult(
        String ruleId,
        int ruleVersion,
        String instanceId,
        String partitionKey,
        String groupKey,
        String triggerEventId,
        long matchedAt,
        Map<String, Object> bindings,
        String idempotencyKey) {

    public MatchResult {
        if (ruleId == null || partitionKey == null || idempotencyKey == null) {
            throw new IllegalArgumentException("E_MATCH_NULL_PART");
        }
        bindings = Immutables.copyAttributes(bindings);
    }
}
