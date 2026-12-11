package cep.test;

import cep.api.model.PartitionSnapshot;
import cep.api.spi.CepEngine;
import cep.runtime.CepEngineImpl;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Judge 1 (spec 1.3): the kernel must be fully drivable from plain Java with no
 * framework, no threads and no external systems, and its snapshot must be
 * byte-deterministic.
 */
class SnapshotRoundTripTest {

    @Test
    void engineIsDrivableWithoutAnyFramework() throws Exception {
        CepEngineImpl engine = Fixtures.engine(Fixtures.simpleRule("r1", "temperature", "temperature", 80));
        engine.start();

        assertEquals(CepEngine.OfferResult.ACCEPTED,
                engine.offer(Fixtures.event("e1", "dev-1", 1_000)));

        PartitionSnapshot snapshot = engine.snapshot();
        assertTrue(snapshot.size() > 24, "snapshot must contain header + payload");
    }

    @Test
    void hundredSnapshotsAreByteIdentical() throws Exception {
        CepEngineImpl engine = Fixtures.engine(Fixtures.simpleRule("r1", "temperature", "temperature", 80));
        engine.start();
        engine.offer(Fixtures.event("e1", "dev-1", 1_000));
        engine.offer(Fixtures.event("e2", "dev-2", 2_000));

        byte[] first = engine.snapshot().data();
        for (int i = 0; i < 100; i++) {
            assertArrayEquals(first, engine.snapshot().data(), "snapshot #" + i + " differs");
        }
    }

    @Test
    void restoreThenSnapshotProducesTheSameBytes() throws Exception {
        CepEngineImpl source = Fixtures.engine(Fixtures.simpleRule("r1", "temperature", "temperature", 80));
        source.start();
        source.offer(Fixtures.event("e1", "dev-1", 1_000));
        source.offer(Fixtures.event("e2", "dev-2", 2_000));
        byte[] original = source.snapshot().data();

        CepEngineImpl target = Fixtures.engine(Fixtures.simpleRule("r1", "temperature", "temperature", 80));
        target.restore(new PartitionSnapshot(1, 0, original));

        assertArrayEquals(original, target.snapshot().data());
    }

    @Test
    void restoreRejectsADifferentConfig() throws Exception {
        CepEngineImpl source = Fixtures.engine(Fixtures.simpleRule("r1", "temperature", "temperature", 80));
        source.start();
        byte[] bytes = source.snapshot().data();

        CepEngineImpl other = cep.runtime.CepEngines.embedded()
                .sink(new Fixtures.CollectingSink())
                .rule(Fixtures.simpleRule("r1", "temperature", "temperature", 80))
                .dedupCapacity(10)          // differs from 1_000
                .maxInstancesPerRule(1_000)
                .maxWindowEventsPerGroup(50_000)
                .maxCountGroupsPerRule(500)
                .build();

        try {
            other.restore(new PartitionSnapshot(1, 0, bytes));
            throw new AssertionError("restore must fail when the config differs");
        } catch (cep.api.exception.SnapshotException expected) {
            assertEquals("SNAPSHOT_CORRUPTED", expected.code());
        }
    }
}
