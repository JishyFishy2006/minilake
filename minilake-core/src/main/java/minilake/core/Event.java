package minilake.core;

import java.time.Instant;
import java.time.temporal.ChronoUnit;

/**
 * One event. Every field but {@code payload} is required. The payload is JSON kept as text.
 *
 * <p>{@code time} is cut to whole microseconds, the finest a Delta timestamp can hold.
 */
public record Event(String id, Instant time, String source, String type, String payload) {

    public Event {
        require(id, "id");
        require(time, "time");
        require(source, "source");
        require(type, "type");
        time = time.truncatedTo(ChronoUnit.MICROS);
    }

    private static void require(Object value, String field) {
        if (value == null) {
            throw new IllegalArgumentException("Event is missing required field '" + field + "'");
        }
    }
}
