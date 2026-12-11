package cep.core;

import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Bounded FIFO de-duplication over {@code (partitionKey, eventId)}.
 *
 * <p>Insertion order, not access order: with an LRU an event that is re-delivered
 * repeatedly would keep refreshing its own retention and never leave the window.
 * A duplicate hit must NOT be re-inserted for the same reason.
 */
final class DedupWindow {

    record Key(String partitionKey, String eventId) {
    }

    private final int capacity;
    private final LinkedHashMap<Key, Long> seen = new LinkedHashMap<>();

    DedupWindow(int capacity) {
        this.capacity = capacity;
    }

    boolean contains(Key key) {
        return seen.containsKey(key);
    }

    void add(Key key, long eventTime) {
        seen.put(key, eventTime);
        while (seen.size() > capacity) {
            Iterator<Map.Entry<Key, Long>> it = seen.entrySet().iterator();
            it.next();
            it.remove();
        }
    }

    int size() {
        return seen.size();
    }

    int capacity() {
        return capacity;
    }

    /** Insertion order, required for a deterministic snapshot. */
    Iterable<Map.Entry<Key, Long>> entries() {
        return seen.entrySet();
    }
}
