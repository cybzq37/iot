package cep.api.model;

/** Structured error. Delivered through {@code ResultSink.onError}, never as a free-form string. */
public record CepError(
        Code code,
        String ruleId,
        int ruleVersion,
        String partitionKey,
        String groupKey,
        String detail,
        long at) {

    public enum Code {
        // input level: the event was NOT accepted
        OUT_OF_ORDER_REJECTED,
        BAD_ATTRIBUTE,
        GATE_REJECTED,
        /** Accepted but discarded because (partitionKey, eventId) was already seen. */
        DUPLICATE_DROPPED,
        // rule level: the event WAS accepted, only this rule skipped it
        RULE_EVAL_ERROR,
        WINDOW_OVERFLOW,
        INSTANCE_LIMIT_EXCEEDED,
        MISSING_GROUP_FIELD,
        BAD_GROUP_FIELD,
        ILLEGAL_TRANSITION,
        // output level
        SINK_ERROR,
        // persistence level
        SNAPSHOT_FAILED,
        SNAPSHOT_CORRUPTED,
        RULE_MISSING_ON_RESTORE
    }

    public static CepError of(Code code, String detail, long at) {
        return new CepError(code, null, 0, null, null, detail, at);
    }
}
