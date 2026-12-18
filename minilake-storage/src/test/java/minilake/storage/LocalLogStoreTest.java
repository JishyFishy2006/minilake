package minilake.storage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class LocalLogStoreTest extends LogStoreTest {

    @TempDir
    Path table;

    @Test
    void namesLogFilesTheWayDeltaExpects() throws Exception {
        new LocalLogStore(table).create(12, "entry");

        assertEquals("entry", Files.readString(table.resolve("_delta_log/00000000000000000012.json")));
    }

    @Test
    void refusesToReplaceAnExistingVersion() throws Exception {
        LogStore log = new LocalLogStore(table);
        log.create(0, "first");
        assertThrows(FileAlreadyExistsException.class, () -> log.create(0, "second"));
        assertEquals("first", Files.readString(table.resolve("_delta_log/00000000000000000000.json")));
        try (Stream<Path> files = Files.list(table.resolve("_delta_log"))) {
            List<String> names =
                    files.map(file -> file.getFileName().toString()).toList();
            assertEquals(1, names.size());
        }
    }

    @Test
    void latestVersionIsTheHighestNumberedEntry() throws Exception {
        LogStore log = new LocalLogStore(table);
        log.create(0, "a");
        log.create(1, "b");
        log.create(10, "c");
        Files.writeString(table.resolve("_delta_log/notes.txt"), "not an entry");

        assertEquals(10, log.latestVersion());
    }

    @Test
    void latestVersionIsMinusOneWhenThereIsNoLog() throws Exception {
        assertEquals(-1, new LocalLogStore(table).latestVersion());
    }

    @Test
    void canReadLog() throws Exception {
        LogStore log = new LocalLogStore(table);
        log.create(0, "a");
        String read = log.read(0);
        assertEquals("a", read);
    }

    @Override
    LogStore newStore() {
        return new LocalLogStore(table);
    }
}
