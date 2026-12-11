package cep.core;

import cep.api.model.CepRule;

import java.util.List;

/** Factory. Keeps the implementation class out of the public surface. */
public final class PartitionProcessors {

    private PartitionProcessors() {
    }

    public static PartitionProcessor create(List<CepRule> rules, CoreConfig config) {
        return new DefaultPartitionProcessor(rules, config);
    }
}
