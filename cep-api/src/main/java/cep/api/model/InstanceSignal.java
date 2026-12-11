package cep.api.model;

/**
 * Input to the state machine. P1 has exactly one signal: an event arrived.
 * Timer / window-close signals are added in P2.
 */
public sealed interface InstanceSignal {

    record EventArrived(NormalizedEvent event) implements InstanceSignal {
        public EventArrived {
            if (event == null) {
                throw new IllegalArgumentException("E_SIGNAL_NULL_EVENT");
            }
        }
    }
}
