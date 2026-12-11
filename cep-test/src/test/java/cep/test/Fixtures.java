package cep.test;

import cep.api.model.CepRule;
import cep.api.model.ConditionExpr;
import cep.api.model.FieldPath;
import cep.api.model.LiteralValue;
import cep.api.model.Operator;
import cep.api.model.PatternDefinition;
import cep.api.spi.ResultSink;
import cep.api.model.CepError;
import cep.api.model.MatchResult;
import cep.runtime.CepEngineImpl;
import cep.runtime.CepEngines;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

final class Fixtures {

    private Fixtures() {
    }

    static CepRule simpleRule(String ruleId, String eventType, String field, int threshold) {
        return new CepRule(ruleId, 1, new PatternDefinition.Simple(eventType,
                new ConditionExpr.Compare(FieldPath.of(field), Operator.GT,
                        new LiteralValue.Num(java.math.BigDecimal.valueOf(threshold)))));
    }

    static TestEvent event(String eventId, String device, long eventTime) {
        return new TestEvent(eventId, "temperature", device, eventTime, Map.of("temperature", 90));
    }

    static CepEngineImpl engine(ResultSink sink, CepRule... rules) {
        CepEngines.Builder b = CepEngines.embedded()
                .sink(sink)
                .dedupCapacity(1_000)
                .maxInstancesPerRule(1_000)
                .maxWindowEventsPerGroup(50_000)
                .maxCountGroupsPerRule(500);
        for (CepRule r : rules) {
            b.rule(r);
        }
        return b.build();
    }

    static CepEngineImpl engine(CepRule... rules) {
        return engine(new CollectingSink(), rules);
    }

    static final class CollectingSink implements ResultSink {
        final List<MatchResult> matches = new ArrayList<>();
        final List<CepError> errors = new ArrayList<>();

        @Override
        public void onMatch(MatchResult result) {
            matches.add(result);
        }

        @Override
        public void onError(CepError error) {
            errors.add(error);
        }

        boolean hasError(CepError.Code code) {
            return errors.stream().anyMatch(e -> e.code() == code);
        }
    }
}
