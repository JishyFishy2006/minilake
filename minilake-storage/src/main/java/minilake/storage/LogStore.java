package minilake.storage;

import java.io.IOException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.NoSuchFileException;

/** Where a table's numbered log entries live. */
public interface LogStore {

    /**
     * Adds one log entry. Never replaces an existing one.
     *
     * @throws FileAlreadyExistsException if this version is already taken
     */
    void create(long version, String content) throws IOException;

    /** The highest version in the log, or -1 if the log is empty or missing. */
    long latestVersion() throws IOException;

    /**
     * Reads one log entry
     *
     * @throws NoSuchFileException if this version doesn't exist
     */
    String read(long version) throws IOException; 
}
