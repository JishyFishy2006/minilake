package minilake.harness;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.ConcurrentModificationException;
import java.util.List;
import minilake.core.AppendResult;
import minilake.core.Event;
import minilake.core.Table;
import minilake.core.UnknownResultException;
import minilake.parquet.ParquetDataFiles;
import minilake.storage.LocalLogStore;

/**
 * One writer, run as its own process so that it can be killed. It notes each attempt in its history file twice:
 * "started" before the append and the outcome after it. A start with no outcome is an attempt the kill cut off.
 */
final class Writer {

    private static final int MAX_SENDS = 100;
    private static final ObjectMapper JSON = new ObjectMapper();

    private Writer() {}

    /** Arguments: the lake, the seed, and which of the seed's writers this is. */
    public static void main(String[] args) throws Exception {
        long seed = Long.parseLong(args[1]);
        int w = Integer.parseInt(args[2]);
        run(Path.of(args[0]), "w" + w, Harness.plan(seed).get(w), seed * 1000 + w);
    }

    static Path historyFile(Path lake, String sender) {
        return lake.resolve(sender + ".jsonl");
    }

    /** Sends each batch until the table says it holds it, noting every attempt. */
    private static void run(Path lake, String sender, List<Integer> sizes, long faultSeed) throws Exception {
        Path history = historyFile(lake, sender);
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
                ObjectNode line = Harness.line("append", sender);
                line.put("batch", b);
                line.putPOJO("events", events.stream().map(Event::id).toList());
                line.put("outcome", "started");
                note(history, line);
                String outcome;
                try {
                    AppendResult result = table.append(sender, b, events);
                    outcome = result instanceof AppendResult.Saved ? "saved" : "already saved";
                    if (result instanceof AppendResult.Saved s) {
                        line.put("version", s.version());
                    }
                } catch (UnknownResultException e) {
                    outcome = "unknown";
                } catch (ConcurrentModificationException e) {
                    outcome = "failed";
                }
                line.put("outcome", outcome);
                line.put("end", Harness.now());
                note(history, line);
                if (outcome.endsWith("saved")) {
                    break;
                }
            }
        }
    }

    /** Hands the line to the operating system before returning, so killing this process cannot lose it. */
    private static void note(Path history, ObjectNode line) throws IOException {
        Files.writeString(history, JSON.writeValueAsString(line) + "\n", StandardOpenOption.APPEND);
    }

    /** Each attempt has two lines, a start and an outcome. */
    static int attemptsStarted(Path history) throws IOException {
        return (Files.readAllLines(history).size() + 1) / 2;
    }

    /** @return one line per attempt; an attempt cut off by a kill has the outcome "unknown" and no "end" */
    static List<JsonNode> readHistory(Path file) throws IOException {
        String text = Files.readString(file);
        // The kill can land halfway through writing a line, so only lines that end in a newline count.
        List<String> lines =
                text.substring(0, text.lastIndexOf('\n') + 1).lines().toList();
        List<JsonNode> attempts = new ArrayList<>();
        for (int i = 0; i < lines.size(); i++) {
            ObjectNode line = (ObjectNode) JSON.readTree(lines.get(i));
            if (line.get("outcome").asText().equals("started")) {
                if (i < lines.size() - 1) {
                    continue; // the next line is this attempt's outcome
                }
                line.put("outcome", "unknown");
            }
            attempts.add(line);
        }
        return attempts;
    }
}
