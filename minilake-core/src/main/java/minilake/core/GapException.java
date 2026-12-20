package minilake.core;

/** A batch number skipped ahead of the sender's next one. Nothing was saved. */
public class GapException extends IllegalStateException {

    private final long expected;

    GapException(String sender, long batchNumber, long expected) {
        super("Batch " + batchNumber + " from '" + sender + "' skips ahead: expected batch " + expected);
        this.expected = expected;
    }

    /** The batch number the sender should send next. */
    public long expected() {
        return expected;
    }
}
