package minilake.core;

import java.io.IOException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Path;
import java.util.UUID;
import minilake.storage.LocalLogStore;

/** A table of events, stored as a Delta table in its own directory inside the lake. */
public final class Table {

    /** The five event fields. Only the payload may be missing. */
    private static final String SCHEMA = """
        {"type":"struct","fields":[\
        {"name":"id","type":"string","nullable":false,"metadata":{}},\
        {"name":"time","type":"timestamp","nullable":false,"metadata":{}},\
        {"name":"source","type":"string","nullable":false,"metadata":{}},\
        {"name":"type","type":"string","nullable":false,"metadata":{}},\
        {"name":"payload","type":"string","nullable":true,"metadata":{}}]}""";

    private Table() {}

    /**
     * Creates an empty table by writing version 0 of its log.
     *
     * @throws FileAlreadyExistsException if the table already exists
     */
    public static void create(Path lake, String name) throws IOException {
        // The name becomes a directory, so something like "../other" must not escape the lake.
        if (!name.matches("[A-Za-z0-9_-]+")) {
            throw new IllegalArgumentException(
                "Table name '" + name + "' may only use letters, digits, '_' and '-'");
        }
        try {
            new LocalLogStore(lake.resolve(name)).create(0, versionZero());
        } catch (FileAlreadyExistsException e) {
            throw new FileAlreadyExistsException(name, null, "table already exists");
        }
    }

    /** One action per line, as Delta requires. */
    private static String versionZero() {
        long now = System.currentTimeMillis();
        // Delta stores the schema as a JSON string inside the JSON, so its quotes are escaped.
        String schemaString = SCHEMA.replace("\"", "\\\"");
        return """
            {"commitInfo":{"timestamp":%s,"operation":"CREATE TABLE","operationParameters":{},"engineInfo":"minilake"}}
            {"protocol":{"minReaderVersion":1,"minWriterVersion":2}}
            {"metaData":{"id":"%s","format":{"provider":"parquet","options":{}},"schemaString":"%s","partitionColumns":[],"configuration":{},"createdTime":%s}}
            """.formatted(now, UUID.randomUUID(), schemaString, now);
    }
}
