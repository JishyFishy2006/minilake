package minilake.storage;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Locale;

/** Keeps the log in a table's {@code _delta_log} directory on the local disk. */
public final class LocalLogStore implements LogStore {

    private final Path logDir;

    public LocalLogStore(Path tableDir) {
        this.logDir = tableDir.resolve("_delta_log");
    }

    // shortcut: a crash can leave a half-written entry, and nothing is synced to disk. Fixed by #8.
    @Override
    public void create(long version, String content) throws IOException {
        Files.createDirectories(logDir);
        String fileName = String.format(Locale.ROOT, "%020d.json", version);
        Files.writeString(logDir.resolve(fileName), content, StandardOpenOption.CREATE_NEW);
    }
}
