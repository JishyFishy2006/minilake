package minilake.harness;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class HistoryChecksTest {

    @Test
    void neverSentAcceptsATableWithOnlySentEvents() throws IOException {
        String line = """
      {"op":"append","who":"w1","batch":3,"events":["w1-3-0","w1-3-1"], "outcome":"saved"}
    """;
        JsonNode history = new ObjectMapper().readTree(line);
        List<String> events = List.of("w1-3-0", "w1-3-1");
        assertEquals(List.of(), HistoryChecks.neverSent(List.of(history), events));
    }

    @Test
    void neverSentCheckWithInjectedBug() throws IOException {
        String line = """
      {"op":"append","who":"w1","batch":3,"events":["w1-3-0","w1-3-1"], "outcome":"saved"}
    """;
        JsonNode history = new ObjectMapper().readTree(line);
        List<String> events = List.of("w1-3-0", "w1-3-1", "w-9-9");
        assertEquals(List.of("w-9-9 is in table but has no writer"), HistoryChecks.neverSent(List.of(history), events));
    }

    @Test
    void neverSentCheckForUnknowns() throws IOException {
        String line = """
      {"op":"append","who":"w1","batch":3,"events":["w1-3-0","w1-3-1"],"outcome":"unknown"}
      """;
        JsonNode history = new ObjectMapper().readTree(line);
        List<String> events = List.of("w1-3-0", "w1-3-1");
        assertEquals(List.of(), HistoryChecks.neverSent(List.of(history), events));
    }

    @Test
    void everyConfirmedEventAppearsExactlyOnce() throws IOException {
        String line = """
        {"op":"append","who":"w1","batch":3,"events":["w1-3-0","w1-3-1"],"outcome":"saved"}
      """;
        JsonNode history = new ObjectMapper().readTree(line);
        List<String> tableIds = List.of("w1-3-1");
        assertEquals(
                List.of("w1-3-0 was confirmed but appears 0 times"),
                HistoryChecks.confirmedExactlyOnce(List.of(history), tableIds));
    }

    @Test
    void confirmedEventAppearsOnceCheckFailsOnDuplicates() throws IOException {
        String line = """
        {"op":"append","who":"w1","batch":3,"events":["w1-3-0","w1-3-1"],"outcome":"saved"}
      """;
        JsonNode history = new ObjectMapper().readTree(line);
        List<String> tableIds = List.of("w1-3-0", "w1-3-1", "w1-3-1");
        assertEquals(
                List.of("w1-3-1 was confirmed but appears 2 times"),
                HistoryChecks.confirmedExactlyOnce(List.of(history), tableIds));
    }

    @Test
    void confirmedEventAppearsOnceCheckCatchesAlreadySaved() throws IOException {
        String line = """
        {"op":"append","who":"w1","batch":3,"events":["w1-3-0","w1-3-1"],"outcome":"already saved"}
      """;
        JsonNode history = new ObjectMapper().readTree(line);
        List<String> tableIds = List.of("w1-3-1");
        assertEquals(
                List.of("w1-3-0 was confirmed but appears 0 times"),
                HistoryChecks.confirmedExactlyOnce(List.of(history), tableIds));
    }

    @Test
    void confirmedEventAppearsOnceCheckCatchesUnknown() throws IOException {
        String line = """
        {"op":"append","who":"w1","batch":3,"events":["w1-3-0","w1-3-1"],"outcome":"unknown"}
      """;
        JsonNode history = new ObjectMapper().readTree(line);
        List<String> tableIds = List.of();
        assertEquals(List.of(), HistoryChecks.confirmedExactlyOnce(List.of(history), tableIds));
    }

    @Test
    void confirmedEventAppearsOnceCheckCatchesWorksWithReads() throws IOException {
        String line = """
        {"op":"append","who":"w1","batch":3,"events":["w1-3-0","w1-3-1"],"outcome":"saved"}
      """;
        List<JsonNode> histories = new ArrayList<>();
        JsonNode history = new ObjectMapper().readTree(line);
        histories.add(history);
        JsonNode read = new ObjectMapper().readTree("""
        {"op":"read","who":"r1","asOf":1,"ids":["w1-3-0"]}
        """);
        histories.add(read);
        List<String> tableIds = List.of("w1-3-0", "w1-3-1");
        assertEquals(List.of(), HistoryChecks.confirmedExactlyOnce(histories, tableIds));
    }

    @Test
    void unknownBatchesAllOrNothing() throws IOException {
        String line = """
      {"op":"append","who":"w1","batch":3,"events":["w1-3-0","w1-3-1"],"outcome":"unknown"}
      """;
        List<JsonNode> histories = new ArrayList<>();
        JsonNode history = new ObjectMapper().readTree(line);
        histories.add(history);
        List<String> tableIds = List.of("w1-3-0");
        assertEquals(
                List.of("w1 batch 3 is not all there or all missing"),
                HistoryChecks.batchesAllOrNothing(histories, tableIds));
    }

    @Test
    void batchesAllOrNothingWorksWithAllMissing() throws IOException {
        String line = """
      {"op":"append","who":"w1","batch":3,"events":["w1-3-0","w1-3-1"],"outcome":"unknown"}
      """;
        List<JsonNode> histories = new ArrayList<>();
        JsonNode history = new ObjectMapper().readTree(line);
        histories.add(history);
        List<String> tableIds = List.of();
        assertEquals(List.of(), HistoryChecks.batchesAllOrNothing(histories, tableIds));
    }

    @Test
    void batchesAllOrNothingCatchesDuplicates() throws IOException {
        String line = """
      {"op":"append","who":"w1","batch":3,"events":["w1-3-0","w1-3-1"],"outcome":"unknown"}
      """;
        List<JsonNode> histories = new ArrayList<>();
        JsonNode history = new ObjectMapper().readTree(line);
        histories.add(history);
        List<String> tableIds = List.of("w1-3-0", "w1-3-1", "w1-3-1");
        assertEquals(
                List.of("w1 batch 3 is not all there or all missing"),
                HistoryChecks.batchesAllOrNothing(histories, tableIds));
    }

    @Test
    void batchesAllOrNothingCatchesDuplicateBatches() throws IOException {
        String line = """
      {"op":"append","who":"w1","batch":3,"events":["w1-3-0","w1-3-1"],"outcome":"unknown"}
      """;
        List<JsonNode> histories = new ArrayList<>();
        JsonNode history = new ObjectMapper().readTree(line);
        histories.add(history);
        List<String> tableIds = List.of("w1-3-0", "w1-3-0", "w1-3-1", "w1-3-1");
        assertEquals(
                List.of("w1 batch 3 is not all there or all missing"),
                HistoryChecks.batchesAllOrNothing(histories, tableIds));
    }

    @Test
    void batchesAllOrNothingWorksWithAllThere() throws IOException {
        String line = """
      {"op":"append","who":"w1","batch":3,"events":["w1-3-0","w1-3-1"],"outcome":"unknown"}
      """;
        List<JsonNode> histories = new ArrayList<>();
        JsonNode history = new ObjectMapper().readTree(line);
        histories.add(history);
        List<String> tableIds = List.of("w1-3-0", "w1-3-1");
        assertEquals(List.of(), HistoryChecks.batchesAllOrNothing(histories, tableIds));
    }

    @Test
    void batchesAllOrNothingCatchesHalfFailedBatch() throws IOException {
        String line = """
      {"op":"append","who":"w1","batch":3,"events":["w1-3-0","w1-3-1"],"outcome":"failed"}
      """;
        List<JsonNode> histories = new ArrayList<>();
        JsonNode history = new ObjectMapper().readTree(line);
        histories.add(history);
        List<String> tableIds = List.of("w1-3-0");
        assertEquals(
                List.of("w1 batch 3 is not all there or all missing"),
                HistoryChecks.batchesAllOrNothing(histories, tableIds));
    }

    @Test
    void batchesAllOrNothingCatchesFirstEventMissing() throws IOException {
        String line = """
      {"op":"append","who":"w1","batch":3,"events":["w1-3-0","w1-3-1"],"outcome":"unknown"}
      """;
        List<JsonNode> histories = new ArrayList<>();
        JsonNode history = new ObjectMapper().readTree(line);
        histories.add(history);
        List<String> tableIds = List.of("w1-3-1");
        assertEquals(
                List.of("w1 batch 3 is not all there or all missing"),
                HistoryChecks.batchesAllOrNothing(histories, tableIds));
    }

    @Test
    void readsNeverSeeHalfFinishedWrites() throws IOException {
        JsonNode read = new ObjectMapper().readTree("""
        {"op":"read","who":"r1","asOf":1,"ids":["w1-3-0"]}
        """);
        Map<Long, List<String>> idsByVersion = Map.of(0L, List.of(), 1L, List.of("w1-3-0", "w1-3-1"));
        assertEquals(
                List.of("r1 read version 1 but got [w1-3-0] instead of [w1-3-0, w1-3-1]"),
                HistoryChecks.readsMatchTheirVersion(List.of(read), idsByVersion));
    }

    @Test
    void readsNeverSeeFutureWrites() throws IOException {
        JsonNode read = new ObjectMapper().readTree("""
        {"op":"read","who":"r1","asOf":1,"ids":["w1-3-0","w1-3-1","w1-4-2"]}
        """);
        Map<Long, List<String>> idsByVersion =
                Map.of(0L, List.of(), 1L, List.of("w1-3-0", "w1-3-1"), 2L, List.of("w1-3-0", "w1-3-1", "w1-4-2"));
        assertEquals(
                List.of("r1 read version 1 but got [w1-3-0, w1-3-1, w1-4-2] instead of [w1-3-0, w1-3-1]"),
                HistoryChecks.readsMatchTheirVersion(List.of(read), idsByVersion));
    }

    @Test
    void readsNeverSeeHalfFinishedPassesSuccessfulReadsAndWrites() throws IOException {
        List<JsonNode> histories = new ArrayList<>();
        histories.add(new ObjectMapper().readTree("""
            {"op":"read","who":"r1","asOf":0,"ids":[]}
            """));
        histories.add(new ObjectMapper().readTree("""
          {"op":"read","who":"r2","asOf":1,"ids":["w1-3-0","w1-3-1"]}
          """));
        histories.add(new ObjectMapper().readTree("""
          {"op":"append","who":"w1","batch":3,"events":["w1-3-0","w1-3-1"],"outcome":"saved"}
          """));
        Map<Long, List<String>> idsByVersion =
                Map.of(0L, List.of(), 1L, List.of("w1-3-0", "w1-3-1"), 2L, List.of("w0-1-0", "w1-3-0", "w1-3-1"));
        assertEquals(List.of(), HistoryChecks.readsMatchTheirVersion(histories, idsByVersion));
    }

    @Test
    void failedBatchInTheTableIsReported() throws IOException {
        String line = """
        {"op":"append","who":"w0","batch":1,"events":["w0-1-0","w0-1-1"],"outcome":"failed"}
      """;
        List<JsonNode> histories = new ArrayList<>();
        histories.add(new ObjectMapper().readTree(line));
        List<String> tableIds = List.of("w0-1-0", "w0-1-1");
        assertEquals(
                List.of("w0 batch 1 failed but is in the table"), HistoryChecks.failedNeverSaved(histories, tableIds));
    }

    @Test
    void failedBatchMissingFromTheTableIsFine() throws IOException {
        List<JsonNode> histories = new ArrayList<>();
        histories.add(new ObjectMapper().readTree("""
          {"op":"append","who":"w0","batch":1,"events":["w0-1-0","w0-1-1"],"outcome":"failed"}
          """));
        assertEquals(List.of(), HistoryChecks.failedNeverSaved(histories, List.of()));
    }

    @Test
    void failedThenUnknownMayBeInTheTable() throws IOException {
        List<JsonNode> histories = new ArrayList<>();
        histories.add(new ObjectMapper().readTree("""
          {"op":"append","who":"w0","batch":1,"events":["w0-1-0","w0-1-1"],"outcome":"failed"}
          """));
        histories.add(new ObjectMapper().readTree("""
          {"op":"append","who":"w0","batch":1,"events":["w0-1-0","w0-1-1"],"outcome":"unknown"}
          """));
        assertEquals(List.of(), HistoryChecks.failedNeverSaved(histories, List.of("w0-1-0", "w0-1-1")));
    }

    @Test
    void failedThenSavedMayBeInTheTable() throws IOException {
        List<JsonNode> histories = new ArrayList<>();
        histories.add(new ObjectMapper().readTree("""
          {"op":"append","who":"w0","batch":1,"events":["w0-1-0","w0-1-1"],"outcome":"failed"}
          """));
        histories.add(new ObjectMapper().readTree("""
          {"op":"read","who":"r0","asOf":0,"ids":[]}
          """));
        histories.add(new ObjectMapper().readTree("""
          {"op":"append","who":"w0","batch":1,"events":["w0-1-0","w0-1-1"],"outcome":"saved"}
          """));
        assertEquals(List.of(), HistoryChecks.failedNeverSaved(histories, List.of("w0-1-0", "w0-1-1")));
    }

    @Test
    void anotherWritersSavedBatchDoesNotHideAFailedOne() throws IOException {
        List<JsonNode> histories = new ArrayList<>();
        histories.add(new ObjectMapper().readTree("""
          {"op":"append","who":"w0","batch":1,"events":["w0-1-0"],"outcome":"failed"}
          """));
        histories.add(new ObjectMapper().readTree("""
          {"op":"append","who":"w1","batch":1,"events":["w1-1-0"],"outcome":"saved"}
          """));
        assertEquals(
                List.of("w0 batch 1 failed but is in the table"),
                HistoryChecks.failedNeverSaved(histories, List.of("w0-1-0", "w1-1-0")));
    }

    @Test
    void unknownThenFailedMayBeInTheTable() throws IOException {
        List<JsonNode> histories = new ArrayList<>();
        histories.add(new ObjectMapper().readTree("""
          {"op":"append","who":"w0","batch":1,"events":["w0-1-0"],"outcome":"unknown"}
          """));
        histories.add(new ObjectMapper().readTree("""
          {"op":"append","who":"w0","batch":1,"events":["w0-1-0"],"outcome":"failed"}
          """));
        assertEquals(List.of(), HistoryChecks.failedNeverSaved(histories, List.of("w0-1-0")));
    }

    @Test
    void aBatchThatFailedTwiceIsReportedOnce() throws IOException {
        List<JsonNode> histories = new ArrayList<>();
        histories.add(new ObjectMapper().readTree("""
          {"op":"append","who":"w0","batch":1,"events":["w0-1-0"],"outcome":"failed"}
          """));
        histories.add(new ObjectMapper().readTree("""
          {"op":"append","who":"w0","batch":1,"events":["w0-1-0"],"outcome":"failed"}
          """));
        assertEquals(
                List.of("w0 batch 1 failed but is in the table"),
                HistoryChecks.failedNeverSaved(histories, List.of("w0-1-0")));
    }

    @Test
    void alreadySavedAfterOnlyFailuresIsReported() throws IOException {
        List<JsonNode> histories = new ArrayList<>();
        histories.add(new ObjectMapper().readTree("""
          {"op":"append","who":"w0","batch":1,"events":["w0-1-0"],"outcome":"failed"}
          """));
        histories.add(new ObjectMapper().readTree("""
          {"op":"append","who":"w0","batch":1,"events":["w0-1-0"],"outcome":"already saved"}
          """));
        assertEquals(
                List.of("w0 batch 1 failed but is in the table"),
                HistoryChecks.failedNeverSaved(histories, List.of("w0-1-0")));
    }
}
