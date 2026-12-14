package minilake.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TableTest {

    @TempDir Path lake;

    @Test
    void duckDbOpensANewTableAsEmptyWithTheFiveEventFields() throws Exception {
        Table.create(lake, "events");

        try (var db = DriverManager.getConnection("jdbc:duckdb:"); var sql = db.createStatement()) {
            sql.execute("INSTALL delta");   // downloads DuckDB's Delta reader on first use
            sql.execute("LOAD delta");
            try (var rows = sql.executeQuery("SELECT * FROM delta_scan('" + lake.resolve("events") + "')")) {
                var meta = rows.getMetaData();
                List<String> columns = new ArrayList<>();
                for (int i = 1; i <= meta.getColumnCount(); i++) {
                    columns.add(meta.getColumnName(i) + " " + meta.getColumnTypeName(i));
                }
                assertEquals(
                    List.of(
                        "id VARCHAR",
                        "time TIMESTAMP WITH TIME ZONE",
                        "source VARCHAR",
                        "type VARCHAR",
                        "payload VARCHAR"),
                    columns);
                assertFalse(rows.next());
            }
        }
    }

    @Test
    void creatingATableThatExistsFailsAndLeavesItUnchanged() throws Exception {
        Table.create(lake, "events");
        Path versionZero = lake.resolve("events/_delta_log/00000000000000000000.json");
        String before = Files.readString(versionZero);

        var error = assertThrows(FileAlreadyExistsException.class, () -> Table.create(lake, "events"));

        assertEquals("events: table already exists", error.getMessage());
        assertEquals(before, Files.readString(versionZero));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "..", "../outside", "/", "a/b", "a b"})
    void rejectsNamesThatAreNotPlainDirectoryNames(String name) {
        assertThrows(IllegalArgumentException.class, () -> Table.create(lake.resolve("lake"), name));
    }
}
