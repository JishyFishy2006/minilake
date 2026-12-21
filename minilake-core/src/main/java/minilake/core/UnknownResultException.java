package minilake.core;

import java.io.IOException;

/** A commit failed and the log could not be checked. The batch may or may not be saved. */
public class UnknownResultException extends IOException {
    UnknownResultException(Throwable cause) {
        super("Could not read log due to", cause);
    }
}
