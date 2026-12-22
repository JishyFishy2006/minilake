package minilake.harness;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import minilake.storage.LocalLogStore;
import minilake.storage.LogStore;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class HarnessTest {

    @TempDir
    Path tmp;

    @Test
    void sameSeedPlansSameWork() {
        assertEquals(Harness.plan(7), Harness.plan(7));
        assertNotEquals(Harness.plan(7), Harness.plan(8));
    }

    @Test
    void sameSeedInjectsSameFaults() throws IOException {
        assertEquals(outcomes(5), outcomes(5));
        assertNotEquals(outcomes(5), outcomes(6));
    }

    @Test
    void aLongOutageEndsInAFailedAppendAndTheRunStillPasses() throws IOException {
        boolean sawFailed = false;
        for (long seed = 0; seed < 30 && !sawFailed; seed++) {
            Harness.Result result = Harness.run(seed, tmp);
            assertEquals(List.of(), result.problems());
            sawFailed = Files.readString(result.history()).contains("\"outcome\":\"failed\"");
        }
        assertTrue(sawFailed, "no append ended in failed across 30 seeds");
    }

    @Test
    void someOutagesOutlastCoresRetries() throws IOException {
        int longest = 0;
        for (long seed = 0; seed < 20; seed++) {
            FaultyLogStore store =
                    new FaultyLogStore(new LocalLogStore(Files.createTempDirectory(tmp, "outage")), seed);
            int run = 0;
            for (int v = 0; v < 1000; v++) {
                try {
                    store.create(v, "x");
                    run = 0;
                } catch (IOException e) {
                    if (e.getMessage().startsWith("injected: log unavailable")) {
                        longest = Math.max(longest, ++run);
                    } else {
                        run = 0;
                    }
                }
            }
        }
        assertTrue(longest > 200, "longest outage was " + longest + " creates; core retries 200 times");
    }

    /** Creates 40 entries on a faulty store and notes, for each call, whether it worked or where it failed. */
    private List<String> outcomes(long seed) throws IOException {
        LogStore real = new LocalLogStore(Files.createTempDirectory(tmp, "faults"));
        FaultyLogStore store = new FaultyLogStore(real, seed);
        List<String> outcomes = new ArrayList<>();
        for (int v = 0; v < 40; v++) {
            try {
                store.create(v, "x");
                outcomes.add("ok");
            } catch (IOException e) {
                outcomes.add(real.latestVersion() >= v ? "after" : "before");
                if (real.latestVersion() < v) {
                    real.create(v, "x");
                }
            }
        }
        return outcomes;
    }

    @Test
    void realRunHasNoGapsAndSavesAHistory() throws IOException {
        Harness.Result result = Harness.run(3, tmp);
        assertEquals(List.of(), result.problems());
        String history = Files.readString(result.history());
        assertTrue(history.contains("\"op\":\"append\""));
        assertTrue(history.contains("\"op\":\"read\""));
    }

    @Test
    void noGapsCatchesAVersionSkip() throws IOException {
        LogStore real = new LocalLogStore(tmp);
        LogStore skipping = new LogStore() {
            public void create(long version, String content) throws IOException {
                real.create(version == 2 ? 3 : version, content);
            }

            public long latestVersion() throws IOException {
                return real.latestVersion();
            }

            public String read(long version) throws IOException {
                return real.read(version);
            }
        };
        for (int v = 0; v < 3; v++) {
            skipping.create(v, "x");
        }
        List<String> problems = NoGaps.check(skipping);
        assertEquals(1, problems.size());
        assertTrue(problems.get(0).contains("2"));
        assertEquals(List.of(), NoGaps.check(new LocalLogStore(Files.createTempDirectory(tmp, "ok"))));
    }

    @Test
    void failedRunPrintsSeedAndHistoryPath() {
        Harness.Result failed = new Harness.Result(42, tmp.resolve("history.jsonl"), List.of("a gap"));
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        Main.report(failed, new PrintStream(out));
        assertTrue(out.toString().contains("seed 42"));
        assertTrue(out.toString().contains(tmp.resolve("history.jsonl").toString()));
    }
}
