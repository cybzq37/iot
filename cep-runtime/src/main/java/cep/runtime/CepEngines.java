package cep.runtime;

import cep.api.model.CepRule;
import cep.api.spi.ResultSink;

import java.util.ArrayList;
import java.util.List;

/**
 * Assembler for the embedded engine. Every capacity limit is mandatory:
 * no defaults are inferred from the rule set.
 */
public final class CepEngines {

    private CepEngines() {
    }

    public static Builder embedded() {
        return new Builder();
    }

    public static final class Builder {
        private final List<CepRule> rules = new ArrayList<>();
        private ResultSink sink;
        private Integer dedupCapacity;
        private Integer maxInstancesPerRule;
        private Integer maxWindowEventsPerGroup;
        private Integer maxCountGroupsPerRule;
        private int partitionId = 0;

        public Builder rules(List<CepRule> rules) {
            this.rules.addAll(rules);
            return this;
        }

        public Builder rule(CepRule rule) {
            this.rules.add(rule);
            return this;
        }

        public Builder sink(ResultSink sink) {
            this.sink = sink;
            return this;
        }

        public Builder dedupCapacity(int v) {
            this.dedupCapacity = v;
            return this;
        }

        public Builder maxInstancesPerRule(int v) {
            this.maxInstancesPerRule = v;
            return this;
        }

        public Builder maxWindowEventsPerGroup(int v) {
            this.maxWindowEventsPerGroup = v;
            return this;
        }

        public Builder maxCountGroupsPerRule(int v) {
            this.maxCountGroupsPerRule = v;
            return this;
        }

        public Builder partitionId(int v) {
            this.partitionId = v;
            return this;
        }

        public CepEngineImpl build() {
            require(sink, "sink");
            require(dedupCapacity, "dedupCapacity");
            require(maxInstancesPerRule, "maxInstancesPerRule");
            require(maxWindowEventsPerGroup, "maxWindowEventsPerGroup");
            require(maxCountGroupsPerRule, "maxCountGroupsPerRule");
            return new CepEngineImpl(rules, sink, partitionId, dedupCapacity, maxInstancesPerRule,
                    maxWindowEventsPerGroup, maxCountGroupsPerRule);
        }

        private static void require(Object v, String name) {
            if (v == null) {
                throw new IllegalStateException("E_CONFIG_REQUIRED: " + name);
            }
        }
    }
}
