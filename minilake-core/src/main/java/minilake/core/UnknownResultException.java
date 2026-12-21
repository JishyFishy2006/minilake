package minilake.core;

import java.io.IOException;

/** A commit failed and the log could not be checked. The batch may or may not be saved. */
public class UnknownResultException extends IOException {
    UnknownResultException(Throwable cause) {
        super("Batch may or may not be saved: resend it with the same batch number and events", cause);
    }
}
