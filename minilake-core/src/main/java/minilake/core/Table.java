package minilake.core;

import java.io.IOException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;
import minilake.storage.LocalLogStore;
import minilake.storage.LogStore;
import java.util.ArrayList;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.HashSet;
import java.util.Set;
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

    private final Path dir;
    private final LogStore log;
    private final DataFiles dataFiles;
    private long version;
    private static final int SUPPORTED_READER_VERSION = 1;

    private Table(Path dir, LogStore log, DataFiles dataFiles, long version) {
        this.dir = dir;
        this.log = log;
        this.dataFiles = dataFiles;
        this.version = version;
    }

    /**
     * Creates an empty table by writing version 0 of its log.
     *
     * @throws FileAlreadyExistsException if the table already exists
     */
    public static void create(Path lake, String name) throws IOException {
        try {
            new LocalLogStore(dir(lake, name)).create(0, versionZero());
        } catch (FileAlreadyExistsException e) {
            throw new FileAlreadyExistsException(name, null, "table already exists");
        }
    }

    /**
     * Opens a table that {@link #create} made, ready to append to.
     *
     * @throws NoSuchFileException if the table does not exist
     */
    public static Table open(Path lake, String name, DataFiles dataFiles) throws IOException {
        Path dir = dir(lake, name);
        LogStore log = new LocalLogStore(dir);
        // shortcut: assumes this is the only writer. #9 handles others committing first.
        long version = log.latestVersion();
        if (version < 0) {
            throw new NoSuchFileException(name, null, "table does not exist");
        }
        return new Table(dir, log, dataFiles, version);
    }

    /**
     * Saves the events as one new data file plus one log entry that adds it to the table.
     *
     * @return the table version that now holds the events
     */
    public long append(List<Event> events) throws IOException {
        if (events.isEmpty()) {
            throw new IllegalArgumentException("A batch needs at least one event");
        }
        // Until the log entry exists, the file is not part of the table, so a failure in between hides it.
        String file = UUID.randomUUID() + ".parquet";
        dataFiles.write(dir.resolve(file), events);

        long now = System.currentTimeMillis();
        log.create(version + 1, """
            {"commitInfo":{"timestamp":%s,"operation":"WRITE","operationParameters":{"mode":"Append"},"engineInfo":"minilake"}}
            {"add":{"path":"%s","partitionValues":{},"size":%s,"modificationTime":%s,"dataChange":true,"stats":"{\\"numRecords\\":%s}"}}
            """.formatted(now, file, Files.size(dir.resolve(file)), now, events.size()));
        return ++version;
    }
    /**
     * Uses Read replay through log to construct current view of table at any given version, if version not specified most recent version
     *
     * @return all the events held at table version chosen
     */
    public List <Event> read() throws IOException {
      return read(version);
    }
    public List<Event> read(long asOf) throws IOException {
      if (asOf < 0||asOf > version){
        throw new IllegalArgumentException("Version " + asOf + " is not a valid version");
      }

      ArrayList <Event> events = new ArrayList<>();
      Set <String> files = new HashSet<>();
      ObjectMapper mapper = new ObjectMapper();
      for(long i = 0; i <= asOf; i++){
        List<String> content = log.read(i).lines().toList();
        for (String line : content){
          JsonNode node = mapper.readTree(line);
          if (node.has("protocol")){
            if (node.get("protocol").get("minReaderVersion").asInt() > SUPPORTED_READER_VERSION){
              throw new UnsupportedOperationException("minReaderVersion for file is greater than one");
            }
          }
          if(node.has("add")){
            String file = node.get("add").get("path").asText();
            files.add(file);
          }
          else if (node.has("remove")){
            String file = node.get("remove").get("path").asText();
            files.remove(file);
          }
        }
      }
      for (String file : files){
        List <Event> data = dataFiles.read(dir.resolve(file));
        events.addAll(data);
      }

      
      return events;
    }

  
 
    /** The table's directory. The name becomes a directory, so something like "../other" must not escape the lake. */
    private static Path dir(Path lake, String name) {
        if (!name.matches("[A-Za-z0-9_-]+")) {
            throw new IllegalArgumentException(
                "Table name '" + name + "' may only use letters, digits, '_' and '-'");
        }
        return lake.resolve(name);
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
