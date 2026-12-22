package minilake.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.ConcurrentModificationException;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.LongStream;
import minilake.parquet.ParquetDataFiles;
import minilake.storage.LocalLogStore;
import minilake.storage.LogStore;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TableTest {

    @TempDir
    Path lake;

    @Test
    void duckDbOpensANewTableAsEmptyWithTheFiveEventFields() throws Exception {
        Table.create(lake, "events");

        try (var db = duckDb();
                var rows = db.createStatement().executeQuery("SELECT * FROM " + scan())) {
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

    /** DuckDB ignores these parts, so the test above would not notice if they were wrong. */
    @Test
    void versionZeroRecordsTheCommitTheProtocolAndWhichFieldsAreRequired() throws Exception {
        Table.create(lake, "events");

        List<String> actions = Files.readAllLines(lake.resolve("events/_delta_log/00000000000000000000.json"));

        assertEquals(3, actions.size());
        assertTrue(actions.get(0).contains("\"operation\":\"CREATE TABLE\""));
        assertEquals("{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":2}}", actions.get(1));
        String metaData = actions.get(2).replace("\\", ""); // unescape the schema
        for (String required : List.of("id", "time", "source", "type")) {
            assertTrue(
                    metaData.matches(".*\"name\":\"" + required + "\",\"type\":\"\\w+\",\"nullable\":false.*"),
                    required);
        }
        assertTrue(metaData.contains("\"name\":\"payload\",\"type\":\"string\",\"nullable\":true"));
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

    @Test
    void sixteenThreadsEachWithFiftyAppendsAllHaveWritesStored() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(16);
        Table.create(lake, "events");
        try {
            CountDownLatch latch = new CountDownLatch(1);
            List<Future<List<Long>>> futures = new ArrayList<>();
            for (int i = 0; i < 16; i++) {
                int thread = i;
                int writer = i;
                Future<List<Long>> future = executor.submit(() -> {
                    latch.await();
                    Table table = Table.open(lake, "events", new ParquetDataFiles());
                    List<Long> versions = new ArrayList<>();
                    for (int j = 0; j < 50; j++) {
                        int id = thread * 50 + j;
                        versions.add(saved(table.append("writer-" + writer, j + 1, List.of(event(id)))));
                    }
                    return versions;
                });
                futures.add(future);
            }
            latch.countDown();
            List<Long> versions = new ArrayList<>();
            for (Future<List<Long>> future : futures) {
                versions.addAll(future.get());
            }
            assertEquals(
                    LongStream.rangeClosed(1, 800).boxed().toList(),
                    versions.stream().sorted().toList());
            List<Event> list = duckDbEvents();
            Set<Event> set = new HashSet<>(list);
            assertEquals(800, list.size());
            assertEquals(800, set.size());
        } finally {
            executor.shutdown();
        }
    }

    @Test
    void sixteenTableCreatesOnlyOneWinnerFifteenLosers() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(16);
        try {
            for (int j = 0; j < 12; j++) {
                int id = j;
                String name = "Table" + id;
                CountDownLatch latch = new CountDownLatch(1);
                List<Future<Integer>> futures = new ArrayList<>();
                for (int i = 0; i < 16; i++) {
                    int thread = i;
                    Future<Integer> future = executor.submit(() -> {
                        latch.await();
                        Table.create(lake, name);
                        return thread;
                    });
                    futures.add(future);
                }
                latch.countDown();
                int successes = 0;
                int failures = 0;
                for (Future<Integer> future : futures) {
                    try {
                        future.get();
                        successes++;
                    } catch (ExecutionException e) {
                        assertInstanceOf(FileAlreadyExistsException.class, e.getCause());
                        failures++;
                    }
                }
                assertEquals(15, failures);
                assertEquals(1, successes);
                Table table = Table.open(lake, name, new ParquetDataFiles());
                assertTrue(table.read().isEmpty());
            }
        } finally {
            executor.shutdown();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "..", "../outside", "/", "a/b", "a b"})
    void rejectsNamesThatAreNotPlainDirectoryNames(String name) {
        assertThrows(IllegalArgumentException.class, () -> Table.create(lake.resolve("lake"), name));
    }

    @Test
    void threeAppendsCreateVersionsOneToThreeAndDuckDbReturnsExactlyTheEventsSent() throws Exception {
        Table.create(lake, "events");
        Table table = Table.open(lake, "events", new ParquetDataFiles());

        List<Long> versions = List.of(
                saved(table.append("sender", 1, List.of(event(1), event(2)))),
                saved(table.append("sender", 2, List.of(event(3)))),
                saved(table.append("sender", 3, List.of(event(4), event(5), event(6)))));

        assertEquals(List.of(1L, 2L, 3L), versions);
        assertEquals(List.of(event(1), event(2), event(3), event(4), event(5), event(6)), duckDbEvents());
    }

    @Test
    void readLatestVersionSameAsDuckDBReturn() throws Exception {
        Table.create(lake, "events");
        Table table = Table.open(lake, "events", new ParquetDataFiles());
        table.append("sender", 1, List.of(event(1), event(2)));
        table.append("sender", 2, List.of(event(3)));
        table.append("sender", 3, List.of(event(4), event(5), event(6)));
        List<Event> readEvents = table.read();
        readEvents = readEvents.stream().sorted(Comparator.comparing(Event::id)).toList();
        assertEquals(duckDbEvents(), readEvents);
        assertEquals(6, readEvents.size());
    }

    @Test
    void readVersion() throws Exception {
        Table.create(lake, "events");
        Table table = Table.open(lake, "events", new ParquetDataFiles());
        table.append("sender", 1, List.of(event(1), event(2)));
        table.append("sender", 2, List.of(event(3)));
        table.append("sender", 3, List.of(event(4), event(5), event(6)));
        List<Event> readEvents = table.read(2);
        readEvents = readEvents.stream().sorted(Comparator.comparing(Event::id)).toList();
        assertEquals(List.of(event(1), event(2), event(3)), readEvents);
        assertEquals(3, readEvents.size());
    }

    @ParameterizedTest
    @ValueSource(longs = {-1, 9})
    void readingAVersionThatDoesNotExistFails(long version) throws Exception {
        Table.create(lake, "events");
        Table table = Table.open(lake, "events", new ParquetDataFiles());
        table.append("sender", 1, List.of(event(1), event(2)));
        table.append("sender", 2, List.of(event(3)));
        table.append("sender", 3, List.of(event(4), event(5), event(6)));
        assertThrows(IllegalArgumentException.class, () -> table.read(version));
    }

    @Test
    void rejectsIfVersionMissing() throws Exception {
        Table.create(lake, "events");
        Table table = Table.open(lake, "events", new ParquetDataFiles());
        table.append("sender", 1, List.of(event(1), event(2)));
        table.append("sender", 2, List.of(event(3)));
        table.append("sender", 3, List.of(event(4), event(5), event(6)));
        Files.delete(lake.resolve("events/_delta_log/00000000000000000002.json"));
        assertThrows(NoSuchFileException.class, () -> table.read(3));
    }

    @Test
    void canReadRemoves() throws Exception {
        Table.create(lake, "events");
        Table table = Table.open(lake, "events", new ParquetDataFiles());
        table.append("sender", 1, List.of(event(1), event(2)));
        table.append("sender", 2, List.of(event(3)));
        table.append("sender", 3, List.of(event(4), event(5), event(6)));
        LogStore log = new LocalLogStore(lake.resolve("events"));
        String addLine = log.read(2)
                .lines()
                .filter(line -> line.startsWith("{\"add\""))
                .findFirst()
                .orElseThrow();
        String file =
                new ObjectMapper().readTree(addLine).get("add").get("path").asText();

        // remove it, as version 4
        log.create(4, """
          {"remove":{"path":"%s","dataChange":true}}
          """.formatted(file));

        // open again, so the table sees version 4
        List<Event> readEvents = Table.open(lake, "events", new ParquetDataFiles()).read().stream()
                .sorted(Comparator.comparing(Event::id))
                .toList();
        assertEquals(List.of(event(1), event(2), event(4), event(5), event(6)), readEvents);
    }

    @Test
    void anOpenViewDoesNotChangeAfterALaterAppend() throws Exception {
        Table.create(lake, "events");
        Table writer = Table.open(lake, "events", new ParquetDataFiles());
        writer.append("sender", 1, List.of(event(1), event(2)));
        writer.append("sender", 2, List.of(event(3)));
        writer.append("sender", 3, List.of(event(4), event(5), event(6)));
        Table reader = Table.open(lake, "events", new ParquetDataFiles());
        List<Event> readEventsOne = reader.read();
        writer.append("sender", 4, List.of(event(7)));
        List<Event> readEventsTwo = reader.read();
        assertEquals(readEventsOne, readEventsTwo);
        assertEquals(6, readEventsOne.size());
    }

    @Test
    void refuseReaderVersionAboveOne() throws Exception {
        Table.create(lake, "events");
        LogStore log = new LocalLogStore(lake.resolve("events"));

        log.create(1, """
          {"protocol":{"minReaderVersion" : 2, "minWriterVersion" : 2}}
          """);
        assertThrows(
                UnsupportedOperationException.class,
                () -> Table.open(lake, "events", new ParquetDataFiles()).read());
    }

    @Test
    void aReopenedTableAppendsAfterTheLastVersion() throws Exception {
        Table.create(lake, "events");
        Table.open(lake, "events", new ParquetDataFiles()).append("sender", 1, List.of(event(1)));

        long version = saved(Table.open(lake, "events", new ParquetDataFiles()).append("sender", 2, List.of(event(2))));

        assertEquals(2, version);
        assertEquals(List.of(event(1), event(2)), duckDbEvents());
    }

    @Test
    void openingATableThatDoesNotExistFails() {
        var error = assertThrows(NoSuchFileException.class, () -> Table.open(lake, "events", new ParquetDataFiles()));

        assertEquals("events: table does not exist", error.getMessage());
    }

    @Test
    void aBatchWithAnEventMissingARequiredFieldIsRejectedAndNothingIsWritten() throws Exception {
        Table.create(lake, "events");
        Table table = Table.open(lake, "events", new ParquetDataFiles());

        var error = assertThrows(
                IllegalArgumentException.class,
                () -> table.append(
                        "sender", 1, List.of(event(1), new Event("e2", Instant.now(), null, "order", null))));

        assertEquals("Event is missing required field 'source'", error.getMessage());
        assertEquals(List.of(), duckDbEvents());
        try (var files = Files.list(lake.resolve("events"))) {
            assertEquals(List.of(lake.resolve("events/_delta_log")), files.toList());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"id", "time", "source", "type"})
    void everyFieldButThePayloadIsRequired(String field) {
        Instant now = Instant.now();
        var error = assertThrows(
                IllegalArgumentException.class,
                () -> new Event(
                        field.equals("id") ? null : "e1",
                        field.equals("time") ? null : now,
                        field.equals("source") ? null : "shop",
                        field.equals("type") ? null : "order",
                        null));

        assertEquals("Event is missing required field '" + field + "'", error.getMessage());
    }

    @Test
    void anEmptyBatchIsRejected() throws Exception {
        Table.create(lake, "events");
        Table table = Table.open(lake, "events", new ParquetDataFiles());

        assertThrows(IllegalArgumentException.class, () -> table.append("sender", 1, List.of()));
    }

    @Test
    void thePayloadKeepsAnyJsonUnchangedAndMayBeMissing() throws Exception {
        Table.create(lake, "events");
        List<String> payloads = Arrays.asList(
                "{\"nested\": {\"list\": [1, 2.50, null, true]}, \"text\": \"ünïcødé \\\"quoted\\\" 🙂\"}",
                "  [ 1 ,\n 2 ]  ",
                "42",
                "\"just a string\"",
                null);
        List<Event> events = new ArrayList<>();
        for (int i = 0; i < payloads.size(); i++) {
            events.add(new Event("e" + i, Instant.parse("2026-12-16T10:00:00Z"), "shop", "order", payloads.get(i)));
        }

        Table.open(lake, "events", new ParquetDataFiles()).append("sender", 1, events);

        assertEquals(events, duckDbEvents());
    }

    @Test
    void timeIsKeptToTheMicrosecondTheFinestDeltaCanStore() throws Exception {
        Table.create(lake, "events");
        Event event = new Event("e1", Instant.parse("2026-12-16T10:00:00.123456789Z"), "shop", "order", null);

        Table.open(lake, "events", new ParquetDataFiles()).append("sender", 1, List.of(event));

        assertEquals(Instant.parse("2026-12-16T10:00:00.123456Z"), event.time());
        assertEquals(List.of(event), duckDbEvents());
    }

    @Test
    void eachLogEntryRecordsItsFilesRowCount() throws Exception {
        Table.create(lake, "events");
        Table.open(lake, "events", new ParquetDataFiles()).append("sender", 1, List.of(event(1), event(2), event(3)));

        String entry = Files.readString(lake.resolve("events/_delta_log/00000000000000000001.json"));

        assertTrue(entry.contains("\"stats\":\"{\\\"numRecords\\\":3}\""), entry);
    }

    @Test
    void aWriterThatLosesTheRaceStillSavesItsBatch() throws Exception {
        Table.create(lake, "events");
        Table table1 = Table.open(lake, "events", new ParquetDataFiles());
        Table table2 = Table.open(lake, "events", new ParquetDataFiles());
        long version1 = saved(table1.append("sender-1", 1, List.of(event(1), event(2), event(3))));
        long version2 = saved(table2.append("sender-2", 1, List.of(event(4), event(5), event(6))));
        List<Event> read = duckDbEvents();
        assertEquals(List.of(event(1), event(2), event(3), event(4), event(5), event(6)), read);
        assertEquals(1, version1);
        assertEquals(2, version2);
    }

    @Test
    void aWriterStillSavesBatchAfterLosingMoreThanOnce() throws Exception {
        Table.create(lake, "events");
        LocalLogStore log = new LocalLogStore(lake.resolve("events"));
        RivalLogStore rival = new RivalLogStore(log, 3);
        Table table = Table.open(lake, "events", new ParquetDataFiles(), rival, time -> {});
        long version = saved(table.append("sender", 1, List.of(event(1))));
        assertEquals(List.of(event(1)), duckDbEvents());
        assertEquals(4, version);
    }

    @Test
    void throwsExceptionIfLosesMoreThanRetries() throws Exception {
        Table.create(lake, "events");
        LocalLogStore log = new LocalLogStore(lake.resolve("events"));
        RivalLogStore rival = new RivalLogStore(log, Table.RETRIES + 1);
        Table table = Table.open(lake, "events", new ParquetDataFiles(), rival, time -> {});
        assertThrows(ConcurrentModificationException.class, () -> table.append("sender", 1, List.of(event(1))));
        assertEquals(List.of(), duckDbEvents());
    }

    @Test
    void throwsExceptionIfProtocolShiftedSinceFail() throws Exception {
        Table.create(lake, "events");
        LocalLogStore log = new LocalLogStore(lake.resolve("events"));
        Table table = Table.open(lake, "events", new ParquetDataFiles(), log, time -> {});
        log.create(1, """
          {"protocol":{"minReaderVersion" : 2, "minWriterVersion" : 2}}
          """);
        assertThrows(IllegalStateException.class, () -> table.append("sender", 1, List.of(event(1))));
        assertThrows(IllegalStateException.class, () -> table.append("sender", 1, List.of(event(1))));
        assertEquals(1, log.latestVersion());
    }

    @Test
    void refusesToAppendWhenTableNeedsNewerWriter() throws Exception {
        Table.create(lake, "events");
        LocalLogStore log = new LocalLogStore(lake.resolve("events"));
        log.create(1, """
          {"protocol":{"minReaderVersion":1,"minWriterVersion":7}}
          """);
        Table table = Table.open(lake, "events", new ParquetDataFiles(), log, time -> {});
        var e = assertThrows(UnsupportedOperationException.class, () -> table.append("sender", 1, List.of(event(1))));
        assertTrue(e.getMessage().contains("7") && e.getMessage().contains("2"));
        assertEquals(1, log.latestVersion());
        try (var files = java.nio.file.Files.list(lake.resolve("events"))) {
            assertEquals(0, files.filter(f -> f.toString().endsWith(".parquet")).count());
        }
    }

    @Test
    void appendsToTableAtWriterVersionTwo() throws Exception {
        Table.create(lake, "events");
        Table table = Table.open(lake, "events", new ParquetDataFiles());
        assertInstanceOf(AppendResult.Saved.class, table.append("sender", 1, List.of(event(1))));
    }

    @Test
    void throwsExceptionIfMetaDataShiftedSinceFail() throws Exception {
        Table.create(lake, "events");
        LocalLogStore log = new LocalLogStore(lake.resolve("events"));
        Table table = Table.open(lake, "events", new ParquetDataFiles(), log, time -> {});
        log.create(1, """
          {"metaData":{"id":"changed"}}
        """);

        assertThrows(IllegalStateException.class, () -> table.append("sender", 1, List.of(event(1))));
    }

    @Test
    void retriesHaveDelays() throws Exception {
        Table.create(lake, "events");
        LocalLogStore log = new LocalLogStore(lake.resolve("events"));
        RivalLogStore rival = new RivalLogStore(log, 3);
        List<Long> delays = new ArrayList<>();
        Sleeper recorder = delays::add;
        Table table = Table.open(lake, "events", new ParquetDataFiles(), rival, recorder);
        table.append("sender", 1, List.of(event(1)));
        assertEquals(3, delays.size());
    }

    @Test
    void longestDelay() throws Exception {
        double longestDelay = Table.getDelay(30);
        double shortestDelay = Table.getDelay(0);
        assertEquals(100, longestDelay);
        assertEquals(10, shortestDelay);
        long doubleDelay = Table.getDelay(1);
        assertEquals(20, doubleDelay);
    }

    @Test
    void retriesHaveExponentialJitterDelays() throws Exception {
        Table.create(lake, "events");
        LocalLogStore log = new LocalLogStore(lake.resolve("events"));
        RivalLogStore rival = new RivalLogStore(log, 3);
        List<Long> delays = new ArrayList<>();
        Sleeper recorder = delays::add;
        Table table = Table.open(lake, "events", new ParquetDataFiles(), rival, recorder);
        table.append("sender", 1, List.of(event(1)));
        assertEquals(3, delays.size());
        assertTrue(delays.get(0) >= 0 && delays.get(0) <= 10);
        assertTrue(delays.get(1) >= 0 && delays.get(1) <= 20);
        assertTrue(delays.get(2) >= 0 && delays.get(2) <= 40);
    }

    @Test
    void fourProcessesCanRetrySeparately() throws Exception {
        Table.create(lake, "events");
        String classpath = System.getProperty("java.class.path");
        List<Process> processes = new ArrayList<>();

        for (int i = 0; i < 4; i++) {
            int writer = i;
            ProcessBuilder builder = new ProcessBuilder(
                    Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                    "-cp",
                    classpath,
                    AppendProcess.class.getName(),
                    lake.toString(),
                    String.valueOf(writer));
            builder.inheritIO();
            Process process = builder.start();
            processes.add(process);
        }
        for (Process process : processes) {
            assertEquals(0, process.waitFor());
        }
        List<Event> list = duckDbEvents();
        Set<Event> set = new HashSet<>(list);
        assertEquals(200, list.size());
        assertEquals(200, set.size());
        assertEquals(200, new LocalLogStore(lake.resolve("events")).latestVersion());
    }

    @Test
    void aRetryReadsTheLogAfterItsWaitNotBefore() throws Exception {
        Table.create(lake, "events");
        LocalLogStore log = new LocalLogStore(lake.resolve("events"));
        List<Long> delays = new ArrayList<>();
        // Another writer commits during the first wait, so a version read before the wait is already taken.
        Sleeper commitsWhileWeWait = delay -> {
            delays.add(delay);
            if (delays.size() == 1) {
                try {
                    log.create(2, "{\"commitInfo\":{}}\n");
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }
        };
        Table table = Table.open(lake, "events", new ParquetDataFiles(), new RivalLogStore(log, 1), commitsWhileWeWait);

        assertEquals(3, saved(table.append("sender", 1, List.of(event(1)))));
        assertEquals(1, delays.size());
    }

    @Test
    void sameBatchSentTwiceStoredOnceAndReturnsAlreadySaved() throws Exception {
        Table.create(lake, "events");
        Table table = Table.open(lake, "events", new ParquetDataFiles());
        AppendResult firstTry = table.append("billing", 1, List.of(event(1)));
        AppendResult secondTry = table.append("billing", 1, List.of(event(2)));
        assertEquals(new AppendResult.AlreadySaved(), secondTry);
        assertEquals(new AppendResult.Saved(1), firstTry);
        assertEquals(List.of(event(1)), table.read());
    }

    @Test
    void senderAndBatchNumberWrittenInLog() throws Exception {
        Table.create(lake, "events");
        Table table = Table.open(lake, "events", new ParquetDataFiles());
        String sender = """
        bil"ling
        """;
        ObjectMapper JSON = new ObjectMapper();
        table.append(sender, 1, List.of(event(1)));
        int found = 0;
        for (String line : Files.readAllLines(lake.resolve("events/_delta_log/00000000000000000001.json"))) {
            JsonNode node = JSON.readTree(line);
            if (node.has("txn")) {
                assertEquals(sender, node.get("txn").get("appId").asText());
                found = 1;
            }
        }
        assertEquals(1, found);
    }

    @Test
    void sameBatchSentTwiceStoredOnceEvenThroughTableOpenAndClose() throws Exception {
        Table.create(lake, "events");
        Table table = Table.open(lake, "events", new ParquetDataFiles());
        AppendResult firstTry = table.append("billing", 1, List.of(event(1)));
        Table tableSecond = Table.open(lake, "events", new ParquetDataFiles());
        AppendResult secondTry = tableSecond.append("billing", 1, List.of(event(2)));
        assertEquals(new AppendResult.AlreadySaved(), secondTry);
        assertEquals(new AppendResult.Saved(1), firstTry);
        assertEquals(List.of(event(1)), table.read());
        Table tableThird = Table.open(lake, "events", new ParquetDataFiles());
        assertEquals(List.of(event(1)), tableThird.read());
    }

    @Test
    void ifTwoWritersWriteSameBatchStoredOnce() throws Exception {
        Table.create(lake, "events");
        Table firstWriter = Table.open(lake, "events", new ParquetDataFiles());
        Table secondWriter = Table.open(lake, "events", new ParquetDataFiles());
        AppendResult firstWrite = firstWriter.append("billing", 1, List.of(event(1)));
        AppendResult secondWrite = secondWriter.append("billing", 1, List.of(event(1)));
        assertEquals(new AppendResult.Saved(1), firstWrite);
        assertEquals(new AppendResult.AlreadySaved(), secondWrite);
    }

    @Test
    void storesSendersBatchNumbersNotVersions() throws Exception {
        Table.create(lake, "events");
        Table table = Table.open(lake, "events", new ParquetDataFiles());
        table.append("billing", 1, List.of(event(1)));
        table.append("billing", 2, List.of(event(2)));
        table.append("agent", 1, List.of(event(3))); // lands in version 3

        AppendResult next = table.append("agent", 2, List.of(event(4)));

        assertEquals(new AppendResult.Saved(4), next);
    }

    @Test
    void aSkippedBatchNumberIsRejected() throws Exception {
        Table.create(lake, "events");
        Table table = Table.open(lake, "events", new ParquetDataFiles());
        table.append("billing", 1, List.of(event(1)));
        var error = assertThrows(GapException.class, () -> table.append("billing", 5, List.of(event(2))));
        assertEquals(2L, error.expected());
        assertEquals(List.of(event(1)), table.read());
    }

    @Test
    void batchNumberSkipCheckWorksWithMultipleTableInstances() throws Exception {
        Table.create(lake, "events");
        Table firstWriter = Table.open(lake, "events", new ParquetDataFiles());
        Table secondWriter = Table.open(lake, "events", new ParquetDataFiles());
        firstWriter.append("billing", 1, List.of(event(1)));
        firstWriter.append("billing", 2, List.of(event(1)));
        AppendResult secondWrite = secondWriter.append("billing", 3, List.of(event(2)));
        assertEquals(new AppendResult.Saved(3), secondWrite);
        var error = assertThrows(GapException.class, () -> firstWriter.append("billing", 5, List.of(event(1))));
        assertEquals(4L, error.expected());
    }

    @Test
    void batchNumbersFailIfZeroOrBelow() throws Exception {
        Table.create(lake, "events");
        Table table = Table.open(lake, "events", new ParquetDataFiles());
        assertThrows(IllegalArgumentException.class, () -> table.append("billing", 0, List.of(event(1))));
        assertThrows(IllegalArgumentException.class, () -> table.append("billing", -12, List.of(event(1))));
    }

    @Test
    void twoSendersCanUseSameBatchNumbers() throws Exception {
        Table.create(lake, "events");
        Table table = Table.open(lake, "events", new ParquetDataFiles());
        table.append("billing", 1, List.of(event(1)));
        table.append("savings", 1, List.of(event(2)));
        assertEquals(List.of(event(1), event(2)), duckDbEvents());
        Table table2 = Table.open(lake, "events", new ParquetDataFiles());
        assertEquals(new AppendResult.AlreadySaved(), table2.append("billing", 1, List.of(event(1))));
        assertEquals(new AppendResult.AlreadySaved(), table2.append("savings", 1, List.of(event(1))));
    }

    @Test
    void fourThreadsSendingSameBatchesOnlyOneWrites() throws Exception {
        Table.create(lake, "events");
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            CountDownLatch latch = new CountDownLatch(1);
            List<Future<AppendResult>> futures = new ArrayList<>();
            for (int i = 0; i < 4; i++) {
                int id = i;
                Future<AppendResult> future = executor.submit(() -> {
                    latch.await();
                    return Table.open(lake, "events", new ParquetDataFiles()).append("billing", 1, List.of(event(id)));
                });
                futures.add(future);
            }
            latch.countDown();
            int successes = 0;
            int failures = 0;
            for (Future<AppendResult> future : futures) {
                if (future.get().equals(new AppendResult.AlreadySaved())) {
                    failures += 1;
                } else if (future.get().equals(new AppendResult.Saved(1))) {
                    successes += 1;
                }
            }
            assertEquals(1, successes);
            assertEquals(3, failures);
            assertEquals(1, duckDbEvents().size());
        } finally {
            executor.shutdown();
        }
    }

    @Test
    void successfulCommitButDiskIssueThrows() throws Exception {
        Table.create(lake, "events");
        LocalLogStore log = new LocalLogStore(lake.resolve("events"));
        DiskErrorStore disk = new DiskErrorStore(log, true, false);
        Table table = Table.open(lake, "events", new ParquetDataFiles(), disk, time -> {});
        AppendResult result = table.append("billing", 1, List.of(event(1)));
        assertEquals(new AppendResult.Saved(1), result);
        assertEquals(List.of(event(1)), duckDbEvents());
        assertEquals(1, disk.latestVersion());
        AppendResult resultTwo = table.append("billing", 2, List.of(event(2)));
        assertEquals(new AppendResult.Saved(2), resultTwo);
    }

    @Test
    void notSuccessfulInitiallyButWorksOnRetry() throws Exception {
        Table.create(lake, "events");
        LocalLogStore log = new LocalLogStore(lake.resolve("events"));
        DiskErrorStore disk = new DiskErrorStore(log, false, false);
        Table table = Table.open(lake, "events", new ParquetDataFiles(), disk, time -> {});
        AppendResult result = table.append("billing", 1, List.of(event(1)));
        assertEquals(new AppendResult.Saved(1), result);
        assertEquals(List.of(event(1)), duckDbEvents());
        assertEquals(1, disk.latestVersion());
    }

    @Test
    void diskErrorAfterAnotherWriterSavedTheBatchReportsAlreadySaved() throws Exception {
        Table.create(lake, "events");
        LocalLogStore log = new LocalLogStore(lake.resolve("events"));
        DiskErrorStore disk = new DiskErrorStore(log, false, false);
        Table table = Table.open(lake, "events", new ParquetDataFiles(), disk, time -> {});
        Table table2 = Table.open(lake, "events", new ParquetDataFiles(), log, time -> {});
        AppendResult result2 = table2.append("billing", 1, List.of(event(1)));
        AppendResult result = table.append("billing", 1, List.of(event(2)));
        assertEquals(new AppendResult.Saved(1), result2);
        assertEquals(List.of(event(1)), duckDbEvents());
        assertEquals(new AppendResult.AlreadySaved(), result);
    }

    @Test
    void throwsUnknownResultWhenLogCannotBeChecked() throws Exception {
        Table.create(lake, "events");
        LocalLogStore log = new LocalLogStore(lake.resolve("events"));
        DiskErrorStore disk = new DiskErrorStore(log, true, true);
        Table table = Table.open(lake, "events", new ParquetDataFiles(), disk, time -> {});
        UnknownResultException error =
                assertThrows(UnknownResultException.class, () -> table.append("billing", 1, List.of(event(1))));
        assertEquals("Disc sync failed", error.getCause().getMessage());
    }

    @Test
    void resendingAfterUnknownReturnsAlreadySavedIfAlreadyCommitted() throws Exception {
        Table.create(lake, "events");
        LocalLogStore log = new LocalLogStore(lake.resolve("events"));
        DiskErrorStore disk = new DiskErrorStore(log, true, true);
        Table table = Table.open(lake, "events", new ParquetDataFiles(), disk, time -> {});
        UnknownResultException error =
                assertThrows(UnknownResultException.class, () -> table.append("billing", 1, List.of(event(1))));
        assertEquals("Disc sync failed", error.getCause().getMessage());
        disk.failsReads = false;
        assertEquals(new AppendResult.AlreadySaved(), table.append("billing", 1, List.of(event(1))));
        assertEquals(List.of(event(1)), duckDbEvents());
    }

    @Test
    void resendingAfterUnknownReturnsSavedIfNotAlreadyCommitted() throws Exception {
        Table.create(lake, "events");
        LocalLogStore log = new LocalLogStore(lake.resolve("events"));
        DiskErrorStore disk = new DiskErrorStore(log, false, true);
        Table table = Table.open(lake, "events", new ParquetDataFiles(), disk, time -> {});
        UnknownResultException error =
                assertThrows(UnknownResultException.class, () -> table.append("billing", 1, List.of(event(1))));
        assertEquals("Disc sync failed", error.getCause().getMessage());
        disk.failsReads = false;
        assertEquals(new AppendResult.Saved(1), table.append("billing", 1, List.of(event(1))));
        assertEquals(List.of(event(1)), duckDbEvents());
    }

    @Test
    void errorMessageStillContainedOnceDiskFull() throws Exception {
        Table.create(lake, "events");
        LocalLogStore log = new LocalLogStore(lake.resolve("events"));
        FullDiskStore full = new FullDiskStore(log);
        Table table = Table.open(lake, "events", new ParquetDataFiles(), full, time -> {});
        ConcurrentModificationException error = assertThrows(
                ConcurrentModificationException.class, () -> table.append("billing", 1, List.of(event(1))));
        assertEquals("Disk full", error.getCause().getMessage());
        assertEquals(0, full.latestVersion());
        assertEquals(List.of(), duckDbEvents());
    }

    static Event event(int n) {
        return new Event(
                "e" + n,
                Instant.parse("2026-12-16T10:00:00.123456Z").plusSeconds(n),
                "shop",
                "order",
                "{\"n\":" + n + "}");
    }

    /** Every event DuckDB finds in the table, ordered by id. */
    List<Event> duckDbEvents() throws Exception {
        List<Event> events = new ArrayList<>();
        try (var db = duckDb();
                var rows = db.createStatement()
                        .executeQuery("SELECT id, time, source, type, payload FROM " + scan() + " ORDER BY id")) {
            while (rows.next()) {
                events.add(new Event(
                        rows.getString(1),
                        rows.getObject(2, OffsetDateTime.class).toInstant(),
                        rows.getString(3),
                        rows.getString(4),
                        rows.getString(5)));
            }
        }
        return events;
    }
    /** A log where a rival takes the version first, a set number of times. */
    static class RivalLogStore implements LogStore {
        private final LogStore real;
        private int rivalsLeft;

        RivalLogStore(LogStore real, int rivals) {
            this.real = real;
            this.rivalsLeft = rivals;
        }

        @Override
        public void create(long version, String content) throws IOException {
            if (rivalsLeft > 0) {
                rivalsLeft--;
                real.create(version, "{\"commitInfo\":{}}\n"); // the rival gets there first
            }
            real.create(version, content); // so this one fails
        }

        @Override
        public long latestVersion() throws IOException {
            return real.latestVersion();
        }

        @Override
        public String read(long version) throws IOException {
            return real.read(version);
        }
    }

    /** A log that simulates logStore throwing a disk issue */
    static class DiskErrorStore implements LogStore {
        private final LogStore real;
        private final boolean writeFirst;
        private boolean failed;
        private boolean failsReads;

        DiskErrorStore(LogStore real, boolean writeFirst, boolean failsReads) {
            this.real = real;
            this.writeFirst = writeFirst;
            this.failsReads = failsReads;
        }

        @Override
        public void create(long version, String content) throws IOException {
            if (failed) {
                real.create(version, content);
                return;
            }
            this.failed = true;
            if (writeFirst) {
                real.create(version, content);
            }
            throw new IOException("Disc sync failed");
        }

        @Override
        public long latestVersion() throws IOException {
            if (failed && failsReads) {
                throw new UnknownResultException(new IOException());
            }
            return real.latestVersion();
        }

        @Override
        public String read(long version) throws IOException {
            if (failed && failsReads) {
                throw new UnknownResultException(new IOException());
            }
            return real.read(version);
        }
    }

    static class FullDiskStore implements LogStore {
        private final LogStore real;

        FullDiskStore(LogStore real) {
            this.real = real;
        }

        @Override
        public void create(long version, String content) throws IOException {
            throw new IOException("Disk full");
        }

        @Override
        public long latestVersion() throws IOException {
            return real.latestVersion();
        }

        @Override
        public String read(long version) throws IOException {
            return real.read(version);
        }
    }

    String scan() {
        return "delta_scan('" + lake.resolve("events") + "')";
    }

    /** A fresh in-memory DuckDB that can read Delta tables. Closing it closes everything opened on it. */
    static Connection duckDb() throws Exception {
        Connection db = DriverManager.getConnection("jdbc:duckdb:");
        try (var sql = db.createStatement()) {
            sql.execute("INSTALL delta"); // downloads DuckDB's Delta reader on first use
            sql.execute("LOAD delta");
        }
        return db;
    }

    @Test
    void aCatchUpBeforeAGapStopsAtAChangeOfTheTablesRules() throws Exception {
        Table.create(lake, "events");
        Table behind = Table.open(lake, "events", new ParquetDataFiles());
        Table.open(lake, "events", new ParquetDataFiles()).append("billing", 1, List.of(event(1)));
        changeMetaData(2);

        // Batch 2 looks like a gap to the table that is behind, and is valid once it has caught up.
        assertThrows(IllegalStateException.class, () -> behind.append("billing", 2, List.of(event(2))));
        assertEquals(2, new LocalLogStore(lake.resolve("events")).latestVersion());
    }

    @Test
    void aBatchAWinnerSavedIsReportedAsSavedEvenIfTheRulesChangedLater() throws Exception {
        Table.create(lake, "events");
        Table behind = Table.open(lake, "events", new ParquetDataFiles());
        Table.open(lake, "events", new ParquetDataFiles()).append("billing", 1, List.of(event(1)));
        changeMetaData(2);

        assertEquals(new AppendResult.AlreadySaved(), behind.append("billing", 1, List.of(event(1))));
    }

    @Test
    void aNullSenderIsRejectedAndNothingIsWritten() throws Exception {
        Table.create(lake, "events");
        Table table = Table.open(lake, "events", new ParquetDataFiles());

        assertThrows(NullPointerException.class, () -> table.append(null, 1, List.of(event(1))));
        assertEquals(0, new LocalLogStore(lake.resolve("events")).latestVersion());
    }

    private void changeMetaData(long version) throws IOException {
        new LocalLogStore(lake.resolve("events")).create(version, "{\"metaData\":{}}\n");
    }

    private static long saved(AppendResult result) {
        return assertInstanceOf(AppendResult.Saved.class, result).version();
    }
}
