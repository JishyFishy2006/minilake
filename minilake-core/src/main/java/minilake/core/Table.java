package minilake.core;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.ConcurrentModificationException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import minilake.storage.LocalLogStore;
import minilake.storage.LogStore;

/**
 * A table of events, stored as a Delta table in its own directory inside the lake.
 * <p>A {@code Table} is meant for one thread, and each writer opens its own.
 */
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
    private final Sleeper sleeper;
    private long version;
    private int writerVersion;
    private final Map<String, Long> mostRecentSendersBatchNumber = new HashMap<>();
    private static final int SUPPORTED_READER_VERSION = 1;
    private static final int SUPPORTED_WRITER_VERSION = 2;
    private static final int CAP = 100;
    private static final int BASE = 10;
    private static final ObjectMapper JSON = new ObjectMapper();
    // A time budget: with CAP, a writer gives up after about 20 seconds of waiting.
    static final int RETRIES = 200;

    private Table(Path dir, LogStore log, DataFiles dataFiles, long version, Sleeper sleeper) {
        this.dir = dir;
        this.log = log;
        this.dataFiles = dataFiles;
        this.version = version;
        this.sleeper = sleeper;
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
     * Opens a table with the given log and sleeper, so tests and the harness can inject failures and skip waits.
     *
     * @throws NoSuchFileException if the table does not exist
     */
    public static Table open(Path lake, String name, DataFiles dataFiles, LogStore log, Sleeper sleeper)
            throws IOException {
        Path dir = dir(lake, name);
        long version = log.latestVersion();
        if (version < 0) {
            throw new NoSuchFileException(name, null, "table does not exist");
        }
        Table table = new Table(dir, log, dataFiles, version, sleeper);
        table.readEntries(0, version);
        return table;
    }

    public static Table open(Path lake, String name, DataFiles dataFiles) throws IOException {
        return open(lake, name, dataFiles, new LocalLogStore(dir(lake, name)), Thread::sleep);
    }

    /**
     * Saves the events as one new data file plus one log entry that adds it to the table.
     *
     * @return {@link AppendResult.Saved} with the new table version, or {@link AppendResult.AlreadySaved}
     * @throws InterruptedException if interrupted while waiting to retry; the batch is not saved
     * @throws ConcurrentModificationException if {@value #RETRIES} tries in a row failed, by losing
     *     a race or by a disk error that left no entry, after up to about 20 seconds of waiting; the batch is not saved
     * @throws UnknownResultException if the commit failed and the log could not be checked; the batch may or may
     *     not be saved, so send it again with the same batch number and events. It is an {@link IOException}
     * @throws UnsupportedOperationException if the table needs a newer Delta writer; nothing is written
     * @throws IllegalStateException if a winning commit changed the schema or protocol; the batch is not saved
     * @throws NullPointerException if the sender is null
     * @throws IllegalArgumentException if a batch is empty or batchNumber <= 0
     * @throws GapException if a BatchNumber is given as an argument for a given number that causes batch numbers to be skipped
     */
    public AppendResult append(String sender, long batchNumber, List<Event> events)
            throws IOException, InterruptedException {
        Objects.requireNonNull(sender, "sender");
        if (events.isEmpty()) {
            throw new IllegalArgumentException("A batch needs at least one event");
        }

        if (batchNumber <= 0L) {
            throw new IllegalArgumentException("A batch number must be a positive integer greater than 0");
        }
        // This table may be behind, so catch up before calling this a gap.
        String change = null;
        if (batchNumber > mostRecentSendersBatchNumber.getOrDefault(sender, 0L) + 1) {
            change = catchUp();
        }
        long latest = mostRecentSendersBatchNumber.getOrDefault(sender, 0L);
        if (batchNumber <= latest) {
            return new AppendResult.AlreadySaved();
        }
        if (change != null) {
            throw new IllegalStateException(change);
        }
        if (batchNumber > latest + 1) {
            throw new GapException(sender, batchNumber, latest + 1);
        }
        if (writerVersion > SUPPORTED_WRITER_VERSION) {
            throw new UnsupportedOperationException("Table needs writer version " + writerVersion + ", but only up to "
                    + SUPPORTED_WRITER_VERSION + " is supported");
        }
        // Until the log entry exists, the file is not part of the table, so a failure in between hides it.
        String file = UUID.randomUUID() + ".parquet";
        dataFiles.write(dir.resolve(file), events);

        long now = System.currentTimeMillis();
        String logString = """
              {"commitInfo":{"timestamp":%s,"operation":"WRITE","operationParameters":{"mode":"Append"},"engineInfo":"minilake"}}
              {"add":{"path":"%s","partitionValues":{},"size":%s,"modificationTime":%s,"dataChange":true,"stats":"{\\"numRecords\\":%s}"}}
              {"txn":{"appId":%s,"version":%s}}
              """.formatted(
                        now,
                        file,
                        Files.size(dir.resolve(file)),
                        now,
                        events.size(),
                        JSON.writeValueAsString(sender),
                        batchNumber);
        int tries = 0;
        IOException lastDiskError = null;
        while (tries < RETRIES) {
            try {
                log.create(version + 1, logString);
                version = version + 1;
                mostRecentSendersBatchNumber.put(sender, batchNumber);
                return new AppendResult.Saved(version);
            } catch (FileAlreadyExistsException e) {
                long maxDelay = getDelay(tries);
                sleeper.sleep(ThreadLocalRandom.current().nextLong(maxDelay + 1));
                change = catchUp();
                if (batchNumber <= mostRecentSendersBatchNumber.getOrDefault(sender, 0L)) {
                    return new AppendResult.AlreadySaved();
                }
                if (change != null) {
                    throw new IllegalStateException(change);
                }
            } catch (IOException e) {
                lastDiskError = e;
                try {
                    if (log.latestVersion() > version && log.read(version + 1).contains(file)) {
                        version++;
                        mostRecentSendersBatchNumber.put(sender, batchNumber);
                        return new AppendResult.Saved(version);
                    }

                } catch (IOException checkError) {
                    UnknownResultException unknown = new UnknownResultException(e);
                    unknown.addSuppressed(checkError);
                    throw unknown;
                }
                long maxDelay = getDelay(tries);
                sleeper.sleep(ThreadLocalRandom.current().nextLong(maxDelay + 1));
            }
            tries++;
        }

        throw new ConcurrentModificationException(
                "Batch not saved: gave up after " + RETRIES + " tries on table " + dir.getFileName(), lastDiskError);
    }
    /**
     * Reads the table as of the latest version this object has seen.
     *
     * @return the events, in no particular order
     */
    public List<Event> read() throws IOException {
        return read(version);
    }

    /**
     * Reads the table as it was at an older version, by replaying the log from version 0 up to it.
     *
     * @return the events, in no particular order
     * @throws IllegalArgumentException if this object has not seen that version
     * @throws UnsupportedOperationException if the table needs a newer Delta reader
     */
    public List<Event> read(long asOf) throws IOException {
        if (asOf < 0) {
            throw new IllegalArgumentException("Version " + asOf + " is not a valid version");
        }
        if (asOf > version) {
            throw new IllegalArgumentException("Version " + asOf + " is newer than this table's version " + version
                    + "; open the table again to see it");
        }

        Set<String> files = new HashSet<>();
        // shortcut: replays from version 0 on every read; checkpoints (build step 5) fix this.
        for (long i = 0; i <= asOf; i++) {
            for (String line : log.read(i).lines().toList()) {
                JsonNode node = JSON.readTree(line);
                if (node.has("protocol")) {
                    int required = node.get("protocol").get("minReaderVersion").asInt();
                    if (required > SUPPORTED_READER_VERSION) {
                        throw new UnsupportedOperationException("Table needs reader version " + required
                                + ", but only up to " + SUPPORTED_READER_VERSION + " is supported");
                    }
                } else if (node.has("add")) {
                    files.add(node.get("add").get("path").asText());
                } else if (node.has("remove")) {
                    files.remove(node.get("remove").get("path").asText());
                }
            }
        }

        List<Event> events = new ArrayList<>();
        for (String file : files) {
            events.addAll(dataFiles.read(dir.resolve(file)));
        }
        return events;
    }

    /**
     * Reads the entries this table has not seen. If one changed the table's rules, the version stays where it was,
     * so a later append cannot commit past that change.
     *
     * @return why nothing more can be appended, or null
     */
    private String catchUp() throws IOException {
        long next = log.latestVersion();
        String change = readEntries(version + 1, next);
        if (change == null) {
            version = next;
        }
        return change;
    }

    /**
     * Records the batch numbers in the log entries from {@code first} to {@code last}.
     *
     * @return a description of the first change to the protocol or metaData among them, or null
     */
    private String readEntries(long first, long last) throws IOException {
        String change = null;
        for (long i = first; i <= last; i++) {
            for (String line : log.read(i).lines().toList()) {
                JsonNode node = JSON.readTree(line);
                if (node.has("protocol")) {
                    writerVersion = node.get("protocol").get("minWriterVersion").asInt();
                }
                if (node.has("txn")) {
                    JsonNode txn = node.get("txn");
                    mostRecentSendersBatchNumber.put(
                            txn.get("appId").asText(), txn.get("version").asLong());
                } else if (change == null && (node.has("protocol") || node.has("metaData"))) {
                    change = "Batch not saved: version " + i + " changed the "
                            + (node.has("protocol") ? "protocol" : "metaData") + " of table " + dir.getFileName();
                }
            }
        }
        return change;
    }

    /** The table's directory. The name becomes a directory, so something like "../other" must not escape the lake. */
    private static Path dir(Path lake, String name) {
        if (!name.matches("[A-Za-z0-9_-]+")) {
            throw new IllegalArgumentException("Table name '" + name + "' may only use letters, digits, '_' and '-'");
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

    static long getDelay(int tries) {
        return (long) Math.min(CAP, BASE * Math.pow(2, tries));
    }
}
