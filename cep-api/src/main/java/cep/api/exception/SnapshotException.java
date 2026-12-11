package cep.api.exception;

/** Snapshot could not be produced or restored. The partition state is left untouched. */
public class SnapshotException extends Exception {

    private final String code;

    public SnapshotException(String code, String message) {
        super(code + ": " + message);
        this.code = code;
    }

    public SnapshotException(String code, String message, Throwable cause) {
        super(code + ": " + message, cause);
        this.code = code;
    }

    public String code() {
        return code;
    }
}
