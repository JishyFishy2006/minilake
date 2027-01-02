package minilake.harness;

import java.io.IOException;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.stream.Stream;

/** {@code --seeds N} runs seeds 1 to N (or {@code --from S} to S+N-1). Exits 1 if any run fails. */
public final class Main {

    private Main() {}

    public static void main(String[] args) throws IOException, InterruptedException {
        int seeds = 20;
        long from = 1;
        for (int i = 0; i < args.length - 1; i += 2) {
            switch (args[i]) {
                case "--seeds" -> seeds = Integer.parseInt(args[i + 1]);
                case "--from" -> from = Long.parseLong(args[i + 1]);
                default -> throw new IllegalArgumentException("Unknown option " + args[i]);
            }
        }
        int failures = 0;
        Path parent = Files.createTempDirectory("minilake-harness-");
        for (long seed = from; seed < from + seeds; seed++) {
            System.out.println("seed " + seed); // printed first, so a crash or hang still shows its seed
            Harness.Result result = Harness.run(seed, parent);
            if (result.problems().isEmpty()) {
                delete(result.history().getParent());
            } else {
                failures++;
                report(result, System.out);
            }
        }
        System.out.println(seeds + " seeds run, " + failures + " failed");
        if (failures == 0) {
            delete(parent);
        }
        System.exit(failures == 0 ? 0 : 1);
    }

    static void report(Harness.Result result, PrintStream out) {
        out.println("FAILED seed " + result.seed() + ", history: " + result.history());
        result.problems().forEach(p -> out.println("  " + p));
    }

    private static void delete(Path dir) throws IOException {
        try (Stream<Path> files = Files.walk(dir)) {
            for (Path p : files.sorted(Comparator.reverseOrder()).toList()) {
                Files.delete(p);
            }
        }
    }
}
