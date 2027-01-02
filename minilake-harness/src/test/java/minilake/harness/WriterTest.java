package minilake.harness;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class WriterTest {

    private static final String STARTED_1 = "{\"batch\":1,\"outcome\":\"started\"}\n";
    private static final String SAVED_1 = "{\"batch\":1,\"outcome\":\"saved\"}\n";
    private static final String STARTED_2 = "{\"batch\":2,\"outcome\":\"started\"}\n";

    @TempDir
    Path tmp;

    @Test
    void aFinishedAttemptIsReadOnce() throws IOException {
        assertEquals(List.of("1 saved"), read(STARTED_1 + SAVED_1));
    }

    @Test
    void anAttemptCutOffByAKillIsUnknown() throws IOException {
        assertEquals(List.of("1 saved", "2 unknown"), read(STARTED_1 + SAVED_1 + STARTED_2));
    }

    @Test
    void aHalfWrittenOutcomeLeavesTheAttemptUnknown() throws IOException {
        assertEquals(List.of("1 unknown"), read(STARTED_1 + SAVED_1.substring(0, 20)));
    }

    @Test
    void aHalfWrittenStartMeansTheAppendNeverBegan() throws IOException {
        assertEquals(List.of("1 saved"), read(STARTED_1 + SAVED_1 + STARTED_2.substring(0, 20)));
        assertEquals(List.of(), read(STARTED_1.substring(0, 20)));
        assertEquals(List.of(), read(""));
    }

    private List<String> read(String content) throws IOException {
        Path file = Files.writeString(tmp.resolve("w0.jsonl"), content);
        return Writer.readHistory(file).stream()
                .map(n -> n.get("batch").asInt() + " " + n.get("outcome").asText())
                .toList();
    }
}
