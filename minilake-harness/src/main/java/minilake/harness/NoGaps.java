package minilake.harness;

import java.io.IOException;
import java.nio.file.NoSuchFileException;
import java.util.ArrayList;
import java.util.List;
import minilake.storage.LogStore;

/** The one check so far: every version from 0 to the latest exists. */
final class NoGaps {

    private NoGaps() {}

    /** @return one message per missing version; empty if there are no gaps */
    static List<String> check(LogStore log) throws IOException {
        List<String> problems = new ArrayList<>();
        long latest = log.latestVersion();
        for (long v = 0; v <= latest; v++) {
            try {
                log.read(v);
            } catch (NoSuchFileException e) {
                problems.add("version " + v + " is missing but the log reaches version " + latest);
            }
        }
        return problems;
    }
}
