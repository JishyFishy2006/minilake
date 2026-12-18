package minilake.parquet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import minilake.core.Event;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ParquetDataFilesTest {

    @TempDir
    Path dir;

    final List<Event> events = List.of(
            new Event("1", Instant.parse("2026-12-16T10:15:30.123456Z"), "shop", "order", "{\"total\": 9.5}"),
            new Event("2", Instant.parse("1969-07-20T20:17:00Z"), "nasa", "landing", null));

    @Test
    void eventsWrittenToAFileReadBackUnchanged() throws Exception {
        Path file = dir.resolve("events.parquet");
        var dataFiles = new ParquetDataFiles();

        dataFiles.write(file, events);

        assertEquals(events, dataFiles.read(file));
    }

    @Test
    void neverReplacesAnExistingFile() throws Exception {
        Path file = dir.resolve("events.parquet");
        var dataFiles = new ParquetDataFiles();
        dataFiles.write(file, events);

        assertThrows(FileAlreadyExistsException.class, () -> dataFiles.write(file, events.subList(0, 1)));
        assertEquals(events, dataFiles.read(file));
    }
}
