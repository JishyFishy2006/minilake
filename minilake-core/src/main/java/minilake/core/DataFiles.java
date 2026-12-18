package minilake.core;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;

/** Writes and reads the files that hold a table's events. Lets core stay free of Parquet and Hadoop. */
public interface DataFiles {

    /**
     * Writes the events to a new file. Never replaces an existing one.
     * The file and its name are on disk when this returns.
     */
    void write(Path file, List<Event> events) throws IOException;

    List<Event> read(Path file) throws IOException;
}
