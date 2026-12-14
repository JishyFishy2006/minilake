package minilake.storage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class LocalLogStoreTest {

    @TempDir Path table;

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
    }
}
