package minilake.storage;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Locale;
import java.util.stream.Stream;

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

    @Override
    public long latestVersion() throws IOException {
        if (!Files.isDirectory(logDir)) {
            return -1;
        }
        try (Stream<Path> files = Files.list(logDir)) {
            return files
                .map(file -> file.getFileName().toString())
                .filter(name -> name.matches("\\d{20}\\.json"))
                .mapToLong(name -> Long.parseLong(name.substring(0, 20)))
                .max()
                .orElse(-1);
        }
    }

    @Override
    public String read(long version) throws IOException {
      String fileName = String.format(Locale.ROOT, "%020d.json", version);
      String content = Files.readString(logDir.resolve(fileName));
      return content;
    }
}
