package cep.api.exception;

/** Rule still has live instances or COUNT state and therefore cannot be unregistered. */
public class RuleInUseException extends Exception {

    public RuleInUseException(String ruleId, String reason) {
        super("rule " + ruleId + " in use: " + reason);
    }
}
