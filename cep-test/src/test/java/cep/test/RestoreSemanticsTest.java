package cep.test;

import cep.api.model.PartitionSnapshot;
import cep.runtime.CepEngineImpl;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Two kinds of numbers: {@code stateVersion} is restored, diagnostics restart at
 * zero. Mixing them makes "same state" mean two different things.
 */
class RestoreSemanticsTest {

    @Test
    void stateVersionIsRestoredButDiagnosticCountersRestart() throws Exception {
        CepEngineImpl source = Fixtures.engine(Fixtures.simpleRule("r1", "temperature", "temperature", 80));
        source.start();
        source.offer(Fixtures.event("e1", "dev-1", 1_000));
        source.offer(Fixtures.event("e1", "dev-1", 1_000));   // duplicate

        assertEquals(1, source.status().acceptedEvents());
        assertEquals(1, source.status().duplicateDropped());
        // The duplicate is NOT an accepted event, so it must not advance the
        // partition stateVersion (spec 3.6.1 increment table).
        assertEquals(1, source.status().stateVersion());

        PartitionSnapshot snapshot = source.snapshot();

        CepEngineImpl target = Fixtures.engine(Fixtures.simpleRule("r1", "temperature", "temperature", 80));
        target.restore(snapshot);

        assertEquals(1, target.status().stateVersion(), "business state is persisted");
        assertEquals(0, target.status().acceptedEvents(), "diagnostics restart at zero");
        assertEquals(0, target.status().duplicateDropped(), "diagnostics restart at zero");
    }

    @Test
    void restoredEngineStillRejectsTheDuplicate() throws Exception {
        CepEngineImpl source = Fixtures.engine(Fixtures.simpleRule("r1", "temperature", "temperature", 80));
        source.start();
        source.offer(Fixtures.event("e1", "dev-1", 1_000));

        CepEngineImpl target = Fixtures.engine(Fixtures.simpleRule("r1", "temperature", "temperature", 80));
        target.restore(source.snapshot());

        Fixtures.CollectingSink sink = new Fixtures.CollectingSink();
        CepEngineImpl observed = Fixtures.engine(sink,
                Fixtures.simpleRule("r1", "temperature", "temperature", 80));
        observed.restore(source.snapshot());
        observed.start();
        observed.offer(Fixtures.event("e1", "dev-1", 1_000));

        assertEquals(0, observed.status().acceptedEvents(), "the dedup window came back with the snapshot");
    }
}
