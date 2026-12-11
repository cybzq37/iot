package cep.api.model;

/** Side effect produced by the kernel. It describes *what*, never *how*. */
public sealed interface Effect {

    record EmitMatch(MatchResult result) implements Effect {
        public EmitMatch {
            if (result == null) {
                throw new IllegalArgumentException("E_EFFECT_NULL");
            }
        }
    }
}
