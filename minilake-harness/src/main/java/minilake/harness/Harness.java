package minilake.harness;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.SplittableRandom;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import minilake.core.Event;
import minilake.core.Table;
import minilake.parquet.ParquetDataFiles;
import minilake.storage.LocalLogStore;

/**
 * Runs writers and readers against one table while the log fails and some writers are killed, and saves what
 * happened as a history.
 */
final class Harness {

    static final int WRITERS = 3;
    static final int READERS = 2;
    static final int BATCHES = 5;
    private static final int MAX_KILL_DELAY_MS = 30;
    private static final int KILLED = 128 + 9; // exit code of a process that got SIGKILL
    private static final ObjectMapper JSON = new ObjectMapper();

    /** @param history the file with one JSON line per append attempt and per read */
    record Result(long seed, Path history, List<String> problems) {}

    private Harness() {}

    /** The work for a seed: for each writer, the number of events in each of its batches. */
    static List<List<Integer>> plan(long seed) {
        Random random = new Random(seed);
        List<List<Integer>> plan = new ArrayList<>();
        for (int w = 0; w < WRITERS; w++) {
            List<Integer> sizes = new ArrayList<>();
            for (int b = 0; b < BATCHES; b++) {
                sizes.add(1 + random.nextInt(3));
            }
            plan.add(sizes);
        }
        return plan;
    }

    /** Runs one seed in a new directory under {@code parent}; the history is {@code history.jsonl} there. */
    static Result run(long seed, Path parent) throws IOException, InterruptedException {
        Path lake = Files.createTempDirectory(parent, "seed-" + seed + "-");
        Table.create(lake, "t");
        List<JsonNode> history = Collections.synchronizedList(new ArrayList<>());
        List<String> problems = new ArrayList<>();
        AtomicBoolean writing = new AtomicBoolean(true);

        List<Process> writers = new ArrayList<>();
        for (int w = 0; w < WRITERS; w++) {
            writers.add(startWriter(lake, seed, w));
        }
        // Aim to kill one or two writers, and always leave one to carry on. A writer that finishes first escapes.
        SplittableRandom random = new SplittableRandom(seed); // Random's first draw is the same for all small seeds
        int kills = random.nextInt(1, WRITERS);
        ExecutorService pool = Executors.newFixedThreadPool(READERS + kills);
        List<Future<?>> killers = new ArrayList<>();
        for (int w = 0; w < kills; w++) {
            Process writer = writers.get(w);
            Path file = Writer.historyFile(lake, "w" + w);
            int attempt = random.nextInt(1, BATCHES + 1);
            int delayMs = random.nextInt(MAX_KILL_DELAY_MS);
            killers.add(pool.submit(() -> {
                killDuring(attempt, writer, file, delayMs);
                return null;
            }));
        }
        List<Future<?>> readers = new ArrayList<>();
        for (int r = 0; r < READERS; r++) {
            String name = "r" + r;
            long readSeed = seed * 1000 + 500 + r;
            readers.add(pool.submit(() -> {
                reader(lake, name, readSeed, writing, history);
                return null;
            }));
        }
        for (int w = 0; w < WRITERS; w++) {
            int exit = writers.get(w).waitFor();
            if (exit != 0 && !(w < kills && exit == KILLED)) {
                problems.add("writer w" + w + " exited with " + exit + ", see " + lake.resolve("w" + w + ".log"));
            }
        }
        writing.set(false);
        collect(killers, problems);
        collect(readers, problems);
        pool.shutdown();

        for (int w = 0; w < WRITERS; w++) {
            history.addAll(Writer.readHistory(Writer.historyFile(lake, "w" + w)));
        }
        history.sort(Comparator.comparingLong(line -> line.get("start").asLong()));
        Path file = lake.resolve("history.jsonl");
        Files.write(file, history.stream().map(JsonNode::toString).toList());
        LocalLogStore log = new LocalLogStore(lake.resolve("t"));
        problems.addAll(NoGaps.check(log));
        try {
            Table table = Table.open(lake, "t", new ParquetDataFiles());
            Map<Long, List<String>> idsByVersion = new HashMap<>();
            for (long v = 0; v <= log.latestVersion(); v++) {
                idsByVersion.put(
                        v, table.read(v).stream().map(Event::id).sorted().toList());
            }
            problems.addAll(HistoryChecks.neverSent(history, idsByVersion.get(log.latestVersion())));
            problems.addAll(HistoryChecks.confirmedExactlyOnce(history, idsByVersion.get(log.latestVersion())));
            problems.addAll(HistoryChecks.batchesAllOrNothing(history, idsByVersion.get(log.latestVersion())));
            problems.addAll(HistoryChecks.readsMatchTheirVersion(history, idsByVersion));
            problems.addAll(HistoryChecks.failedNeverSaved(history, idsByVersion.get(log.latestVersion())));
        } catch (Exception e) {
            problems.add("could not read the table: " + e);
        }
        return new Result(seed, file, problems);
    }

    private static Process startWriter(Path lake, long seed, int w) throws IOException {
        Files.createFile(Writer.historyFile(lake, "w" + w));
        return new ProcessBuilder(
                        Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                        "-cp",
                        System.getProperty("java.class.path"),
                        Writer.class.getName(),
                        lake.toString(),
                        String.valueOf(seed),
                        String.valueOf(w))
                .redirectErrorStream(true)
                .redirectOutput(lake.resolve("w" + w + ".log").toFile())
                .start();
    }

    /**
     * Kills the writer a moment after its given attempt starts. Counting attempts instead of time matters: the first
     * append takes far longer than the rest, so kills timed from the start would nearly all hit batch 1.
     */
    private static void killDuring(int attempt, Process writer, Path history, int delayMs)
            throws IOException, InterruptedException {
        // Each attempt has two lines, so attempt n starts at line 2n - 1.
        while (Files.readAllLines(history).size() < 2 * attempt - 1 && writer.isAlive()) {
            Thread.sleep(1);
        }
        Thread.sleep(delayMs);
        writer.destroyForcibly(); // SIGKILL: no shutdown hooks, no finally blocks
    }

    private static void collect(List<Future<?>> futures, List<String> problems) {
        for (Future<?> f : futures) {
            try {
                f.get();
            } catch (Exception e) {
                problems.add("a thread crashed: " + e.getCause());
            }
        }
    }

    /** Reads the table as of a random version, over and over until the writers are done. */
    private static void reader(Path lake, String name, long seed, AtomicBoolean writing, List<JsonNode> history)
            throws Exception {
        Random random = new Random(seed);
        LocalLogStore log = new LocalLogStore(lake.resolve("t"));
        do {
            long asOf = random.nextLong(log.latestVersion() + 1);
            ObjectNode line = line("read", name);
            line.put("asOf", asOf);
            List<String> ids = Table.open(lake, "t", new ParquetDataFiles()).read(asOf).stream()
                    .map(Event::id)
                    .sorted()
                    .toList();
            line.set("ids", JSON.valueToTree(ids));
            line.put("end", now());
            history.add(line);
        } while (writing.get());
    }

    static ObjectNode line(String op, String who) {
        ObjectNode line = JSON.createObjectNode();
        line.put("op", op);
        line.put("who", who);
        line.put("start", now());
        return line;
    }

    /** Microseconds since 1970. Unlike nanoTime, it can be compared between processes. */
    static long now() {
        return ChronoUnit.MICROS.between(Instant.EPOCH, Instant.now());
    }
}
