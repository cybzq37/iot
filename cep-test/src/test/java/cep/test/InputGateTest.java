package cep.test;

import cep.api.model.CepError;
import cep.api.spi.CepEngine;
import cep.runtime.CepEngineImpl;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** De-duplication, ordering, and the event-vs-rule error split (spec 4.6 / 8.1). */
class InputGateTest {

    @Test
    void duplicateIsAcceptedButNotProcessed() {
        Fixtures.CollectingSink sink = new Fixtures.CollectingSink();
        CepEngineImpl engine = Fixtures.engine(sink, Fixtures.simpleRule("r1", "temperature", "temperature", 80));
        engine.start();

        assertEquals(CepEngine.OfferResult.ACCEPTED, engine.offer(Fixtures.event("e1", "dev-1", 1_000)));
        assertEquals(CepEngine.OfferResult.ACCEPTED, engine.offer(Fixtures.event("e1", "dev-1", 1_000)));

        assertTrue(sink.hasError(CepError.Code.DUPLICATE_DROPPED));
        assertEquals(1, engine.status().acceptedEvents());
    }

    @Test
    void sameEventIdOnAnotherPartitionKeyIsNotADuplicate() {
        Fixtures.CollectingSink sink = new Fixtures.CollectingSink();
        CepEngineImpl engine = Fixtures.engine(sink, Fixtures.simpleRule("r1", "temperature", "temperature", 80));
        engine.start();

        engine.offer(Fixtures.event("e1", "dev-1", 1_000));
        engine.offer(Fixtures.event("e1", "dev-2", 2_000));

        assertFalse(sink.hasError(CepError.Code.DUPLICATE_DROPPED));
        assertEquals(2, engine.status().acceptedEvents());
    }

    @Test
    void replayOfAnOldEventIsDuplicateNotOutOfOrder() {
        Fixtures.CollectingSink sink = new Fixtures.CollectingSink();
        CepEngineImpl engine = Fixtures.engine(sink, Fixtures.simpleRule("r1", "temperature", "temperature", 80));
        engine.start();

        engine.offer(Fixtures.event("e1", "dev-1", 1_000));
        engine.offer(Fixtures.event("e2", "dev-1", 2_000));
        assertEquals(CepEngine.OfferResult.ACCEPTED, engine.offer(Fixtures.event("e1", "dev-1", 1_000)));

        assertTrue(sink.hasError(CepError.Code.DUPLICATE_DROPPED));
        assertFalse(sink.hasError(CepError.Code.OUT_OF_ORDER_REJECTED));
    }

    @Test
    void aGenuinelyLateNewEventIsRejected() {
        Fixtures.CollectingSink sink = new Fixtures.CollectingSink();
        CepEngineImpl engine = Fixtures.engine(sink, Fixtures.simpleRule("r1", "temperature", "temperature", 80));
        engine.start();

        engine.offer(Fixtures.event("e1", "dev-1", 2_000));
        assertEquals(CepEngine.OfferResult.REJECTED_OUT_OF_ORDER,
                engine.offer(Fixtures.event("e3", "dev-1", 1_500)));

        assertTrue(sink.hasError(CepError.Code.OUT_OF_ORDER_REJECTED));
    }

    @Test
    void aBadAttributeIsRejectedAtTheGate() {
        Fixtures.CollectingSink sink = new Fixtures.CollectingSink();
        CepEngineImpl engine = Fixtures.engine(sink, Fixtures.simpleRule("r1", "temperature", "temperature", 80));
        engine.start();

        TestEvent bad = new TestEvent("e1", "temperature", "dev-1", 1_000,
                java.util.Map.of("temperature", new Object()));
        assertEquals(CepEngine.OfferResult.REJECTED_BAD_ATTRIBUTE, engine.offer(bad));
        assertTrue(sink.hasError(CepError.Code.BAD_ATTRIBUTE));
    }

    @Test
    void offerBeforeStartIsGated() {
        CepEngineImpl engine = Fixtures.engine(Fixtures.simpleRule("r1", "temperature", "temperature", 80));
        assertEquals(CepEngine.OfferResult.REJECTED_GATE, engine.offer(Fixtures.event("e1", "dev-1", 1_000)));
    }
}
