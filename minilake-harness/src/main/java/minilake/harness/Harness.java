package minilake.harness;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.ConcurrentModificationException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import minilake.core.AppendResult;
import minilake.core.Event;
import minilake.core.Table;
import minilake.core.UnknownResultException;
import minilake.parquet.ParquetDataFiles;
import minilake.storage.LocalLogStore;

/** Runs writers and readers against one table while the log fails, and saves what happened as a history. */
final class Harness {

    static final int WRITERS = 3;
    static final int READERS = 2;
    static final int BATCHES = 5;
    private static final int MAX_SENDS = 100;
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
    static Result run(long seed, Path parent) throws IOException {
        Path lake = Files.createTempDirectory(parent, "seed-" + seed + "-");
        Table.create(lake, "t");
        List<String> history = Collections.synchronizedList(new ArrayList<>());
        List<String> problems = new ArrayList<>();
        long start = System.nanoTime();
        List<List<Integer>> plan = plan(seed);
        AtomicBoolean writing = new AtomicBoolean(true);

        ExecutorService pool = Executors.newFixedThreadPool(WRITERS + READERS);
        List<Future<?>> writers = new ArrayList<>();
        List<Future<?>> readers = new ArrayList<>();
        for (int w = 0; w < WRITERS; w++) {
            String sender = "w" + w;
            long faultSeed = seed * 1000 + w;
            List<Integer> sizes = plan.get(w);
            writers.add(pool.submit(() -> {
                writer(lake, sender, sizes, faultSeed, history, start);
                return null;
            }));
        }
        for (int r = 0; r < READERS; r++) {
            String name = "r" + r;
            long readSeed = seed * 1000 + 500 + r;
            readers.add(pool.submit(() -> {
                reader(lake, name, readSeed, writing, history, start);
                return null;
            }));
        }
        collect(writers, problems);
        writing.set(false);
        collect(readers, problems);
        pool.shutdown();

        Path file = lake.resolve("history.jsonl");
        Files.write(file, history);
        LocalLogStore log = new LocalLogStore(lake.resolve("t"));
        problems.addAll(NoGaps.check(log));
        // adding history checks
        List<JsonNode> parsed = new ArrayList<>();
        for (String line : history) {
            parsed.add(JSON.readTree(line));
        }
        try {
            Table table = Table.open(lake, "t", new ParquetDataFiles());
            Map<Long, List<String>> idsByVersion = new HashMap<>();
            for (long v = 0; v <= log.latestVersion(); v++) {
                idsByVersion.put(
                        v, table.read(v).stream().map(Event::id).sorted().toList());
            }
            problems.addAll(HistoryChecks.neverSent(parsed, idsByVersion.get(log.latestVersion())));
            problems.addAll(HistoryChecks.confirmedExactlyOnce(parsed, idsByVersion.get(log.latestVersion())));
            problems.addAll(HistoryChecks.batchesAllOrNothing(parsed, idsByVersion.get(log.latestVersion())));
            problems.addAll(HistoryChecks.readsMatchTheirVersion(parsed, idsByVersion));
        } catch (Exception e) {
            problems.add("could not read the table: " + e);
        }
        return new Result(seed, file, problems);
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

    /** Sends each batch until the table says it holds it, noting every attempt. */
    private static void writer(
            Path lake, String sender, List<Integer> sizes, long faultSeed, List<String> history, long start)
            throws Exception {
        Table table = Table.open(
                lake,
                "t",
                new ParquetDataFiles(),
                new FaultyLogStore(new LocalLogStore(lake.resolve("t")), faultSeed),
                t -> Thread.sleep(Math.min(t, 2)));
        for (int b = 1; b <= sizes.size(); b++) {
            List<Event> events = new ArrayList<>();
            for (int i = 0; i < sizes.get(b - 1); i++) {
                events.add(new Event(sender + "-" + b + "-" + i, Instant.EPOCH, sender, "test", null));
            }
            for (int send = 0; send < MAX_SENDS; send++) {
                ObjectNode line = line("append", sender, start);
                line.put("batch", b);
                line.putPOJO("events", events.stream().map(Event::id).toList());
                String outcome;
                try {
                    AppendResult result = table.append(sender, b, events);
                    outcome = result instanceof AppendResult.Saved s ? "saved" : "already saved";
                    if (result instanceof AppendResult.Saved s2) {
                        line.put("version", s2.version());
                    }
                } catch (UnknownResultException e) {
                    outcome = "unknown";
                } catch (ConcurrentModificationException e) {
                    outcome = "failed";
                }
                line.put("outcome", outcome);
                line.put("end", System.nanoTime() - start);
                history.add(JSON.writeValueAsString(line));
                if (outcome.endsWith("saved")) {
                    break;
                }
            }
        }
    }

    /** Reads the table as of a random version, over and over until the writers are done. */
    private static void reader(
            Path lake, String name, long seed, AtomicBoolean writing, List<String> history, long start)
            throws Exception {
        Random random = new Random(seed);
        LocalLogStore log = new LocalLogStore(lake.resolve("t"));
        do {
            long asOf = random.nextLong(log.latestVersion() + 1);
            ObjectNode line = line("read", name, start);
            line.put("asOf", asOf);
            List<String> ids = Table.open(lake, "t", new ParquetDataFiles()).read(asOf).stream()
                    .map(Event::id)
                    .sorted()
                    .toList();
            line.putPOJO("ids", ids);
            line.put("end", System.nanoTime() - start);
            history.add(JSON.writeValueAsString(line));
        } while (writing.get());
    }

    private static ObjectNode line(String op, String who, long start) {
        ObjectNode line = JSON.createObjectNode();
        line.put("op", op);
        line.put("who", who);
        line.put("start", System.nanoTime() - start);
        return line;
    }
}
