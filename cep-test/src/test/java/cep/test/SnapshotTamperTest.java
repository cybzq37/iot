package cep.test;

import cep.api.exception.SnapshotException;
import cep.api.model.PartitionSnapshot;
import cep.runtime.CepEngineImpl;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Gate 9 (spec 9.3.1): corrupted snapshots must be rejected without partial restore. */
class SnapshotTamperTest {

    @Test
    void mutatingTheReturnedArrayDoesNotChangeTheSnapshot() throws Exception {
        CepEngineImpl engine = Fixtures.engine(Fixtures.simpleRule("r1", "temperature", "temperature", 80));
        engine.start();
        engine.offer(Fixtures.event("e1", "dev-1", 1_000));

        PartitionSnapshot snapshot = engine.snapshot();
        byte[] first = snapshot.data();
        byte[] second = snapshot.data();
        assertArrayEquals(first, second);

        second[10] = (byte) 0xFF;
        assertArrayEquals(first, snapshot.data(), "byte[] must be copied on the way out");
    }

    @Test
    void corruptedPayloadIsRejected() throws Exception {
        CepEngineImpl source = Fixtures.engine(Fixtures.simpleRule("r1", "temperature", "temperature", 80));
        source.start();
        source.offer(Fixtures.event("e1", "dev-1", 1_000));

        byte[] bytes = source.snapshot().data();
        bytes[bytes.length - 1] ^= 0x01;

        CepEngineImpl target = Fixtures.engine(Fixtures.simpleRule("r1", "temperature", "temperature", 80));
        SnapshotException e = assertThrows(SnapshotException.class,
                () -> target.restore(new PartitionSnapshot(1, 0, bytes)));
        assertEquals("SNAPSHOT_CORRUPTED", e.code());
    }

    @Test
    void truncatedSnapshotIsRejected() throws Exception {
        CepEngineImpl target = Fixtures.engine(Fixtures.simpleRule("r1", "temperature", "temperature", 80));
        assertThrows(SnapshotException.class,
                () -> target.restore(new PartitionSnapshot(1, 0, new byte[]{1, 2, 3})));
    }

    @Test
    void aDifferentRuleSetIsRejected() throws Exception {
        CepEngineImpl source = Fixtures.engine(Fixtures.simpleRule("r1", "temperature", "temperature", 80));
        source.start();
        byte[] bytes = source.snapshot().data();

        CepEngineImpl target = Fixtures.engine(Fixtures.simpleRule("r1", "temperature", "temperature", 90));
        SnapshotException e = assertThrows(SnapshotException.class,
                () -> target.restore(new PartitionSnapshot(1, 0, bytes)));
        assertEquals("RULE_MISSING_ON_RESTORE", e.code());
    }
}
