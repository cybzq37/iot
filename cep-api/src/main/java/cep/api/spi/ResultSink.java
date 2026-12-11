package cep.api.spi;

import cep.api.model.CepError;
import cep.api.model.MatchResult;

/** Output port. Called synchronously inside {@code offer}; exceptions are isolated. */
public interface ResultSink {

    void onMatch(MatchResult result);

    void onError(CepError error);
}
