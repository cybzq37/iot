package cep.core;

import java.util.ArrayDeque;
import java.util.Deque;

/**
 * Sliding-window state for one COUNT group. Keyed by rule id + version + checksum
 * + group key, so a window can never be reused by a different rule definition.
 */
final class CountState {

    record Key(String ruleId, int ruleVersion, String ruleChecksum, String groupKey)
            implements Comparable<Key> {
        @Override
        public int compareTo(Key o) {
            int c = ruleId.compareTo(o.ruleId);
            if (c != 0) {
                return c;
            }
            c = Integer.compare(ruleVersion, o.ruleVersion);
            if (c != 0) {
                return c;
            }
            c = ruleChecksum.compareTo(o.ruleChecksum);
            return c != 0 ? c : groupKey.compareTo(o.groupKey);
        }
    }

    private final Key key;
    private final Deque<Long> queue = new ArrayDeque<>();
    private long lastEventTime;

    CountState(Key key) {
        this.key = key;
    }

    Key key() {
        return key;
    }

    Deque<Long> queue() {
        return queue;
    }

    long lastEventTime() {
        return lastEventTime;
    }

    void lastEventTime(long t) {
        this.lastEventTime = t;
    }

    boolean isEmpty() {
        return queue.isEmpty();
    }

    int size() {
        return queue.size();
    }
}
