package cep.api.model;

import java.util.Objects;

/** A rule is a structured definition. There is no JSON string inside the kernel. */
public record CepRule(String ruleId, int version, PatternDefinition definition) {

    public CepRule {
        Objects.requireNonNull(definition, "definition");
        if (ruleId == null || ruleId.isEmpty() || ruleId.length() > 64) {
            throw new IllegalArgumentException("E_RULE_ID");
        }
        if (!ruleId.matches("[A-Za-z0-9_.\\-]+")) {
            throw new IllegalArgumentException("E_RULE_ID_CHARSET");
        }
        if (version <= 0) {
            throw new IllegalArgumentException("E_RULE_VERSION");
        }
    }

    /** Canonical, deterministic checksum of the definition (spec 6.3.1). */
    public String checksum() {
        return RuleCanonicalEncoder.checksum(definition);
    }
}
