package cep.api.exception;

/** Rule could not be compiled. Thrown at registration time, never during processing. */
public class CompileException extends Exception {

    private final String code;

    public CompileException(String code, String message) {
        super(code + ": " + message);
        this.code = code;
    }

    public String code() {
        return code;
    }
}
