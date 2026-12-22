package minilake.storage;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Locale;
import java.util.UUID;
import java.util.stream.Stream;

/** Keeps the log in a table's {@code _delta_log} directory on the local disk. */
public final class LocalLogStore implements LogStore {

    private final Path logDir;

    public LocalLogStore(Path tableDir) {
        this.logDir = tableDir.toAbsolutePath().resolve("_delta_log");
    }

    @Override
    public void create(long version, String content) throws IOException {
        Files.createDirectories(logDir);
        Path tempFile = logDir.resolve(UUID.randomUUID() + ".tmp");
        byte[] data = content.getBytes(StandardCharsets.UTF_8);
        try (FileChannel channel =
                FileChannel.open(tempFile, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
            ByteBuffer buffer = ByteBuffer.wrap(data);
            while (buffer.hasRemaining()) {
                channel.write(buffer);
            }
            channel.force(true);
            Files.createLink(file(version), tempFile);
            sync(logDir);
            sync(logDir.getParent());
            sync(logDir.getParent().getParent());
        } finally {
            Files.deleteIfExists(tempFile);
        }
    }

    @Override
    public long latestVersion() throws IOException {
        try {
            if (!Files.isDirectory(logDir)) {
                return -1;
            }
            try (Stream<Path> files = Files.list(logDir)) {
                return files.map(file -> file.getFileName().toString())
                        .filter(name -> name.matches("\\d{20}\\.json"))
                        .mapToLong(name -> Long.parseLong(name.substring(0, 20)))
                        .max()
                        .orElse(-1);
            }
        } catch (UncheckedIOException e) {
            throw e.getCause();
        }
    }

    @Override
    public String read(long version) throws IOException {
        return Files.readString(file(version));
    }

    private void sync(Path path) throws IOException {
        try (FileChannel channel = FileChannel.open(path, StandardOpenOption.READ)) {
            channel.force(true);
        }
    }

    private Path file(long version) {
        return logDir.resolve(String.format(Locale.ROOT, "%020d.json", version));
    }
}
