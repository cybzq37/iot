package cep.core;

/**
 * Everything the kernel needs to know about its host. Deliberately narrow: the core
 * must not depend on the runtime's engine configuration.
 *
 * <p>All four limits are mandatory and positive. They are never inferred from the
 * rule set, so adding a COUNT rule can never invalidate an existing config.
 */
public record CoreConfig(
        int partitionId,
        int dedupCapacity,
        int maxInstancesPerRule,
        int maxWindowEventsPerGroup,
        int maxCountGroupsPerRule) {

    public CoreConfig {
        if (partitionId < 0) {
            throw new IllegalArgumentException("E_PARTITION_ID");
        }
        requirePositive(dedupCapacity, "dedupCapacity");
        requirePositive(maxInstancesPerRule, "maxInstancesPerRule");
        requirePositive(maxWindowEventsPerGroup, "maxWindowEventsPerGroup");
        requirePositive(maxCountGroupsPerRule, "maxCountGroupsPerRule");
    }

    private static void requirePositive(int v, String name) {
        if (v <= 0) {
            throw new IllegalArgumentException("E_CONFIG_POSITIVE: " + name + "=" + v);
        }
    }

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {
        private int partitionId;
        private int dedupCapacity;
        private int maxInstancesPerRule;
        private int maxWindowEventsPerGroup;
        private int maxCountGroupsPerRule;

        public Builder partitionId(int v) {
            this.partitionId = v;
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

        public CoreConfig build() {
            return new CoreConfig(partitionId, dedupCapacity, maxInstancesPerRule,
                    maxWindowEventsPerGroup, maxCountGroupsPerRule);
        }
    }
}
