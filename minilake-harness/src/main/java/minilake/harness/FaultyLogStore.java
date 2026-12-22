package minilake.harness;

import java.io.IOException;
import java.util.Random;
import minilake.storage.LogStore;

/**
 * Wraps a log and, on each {@code create}, picks one of: work normally, fail before writing, write and then fail
 * (the writer is not told it worked), or wait a few milliseconds first. The picks come from the seed.
 * After a failed create, the next {@code latestVersion} sometimes fails too, so the writer cannot check
 * what happened: that is how "unknown" results arise.
 *
 * <p>Rarely, an outage starts: every create fails before writing for up to 399 calls in a row. Core gives up
 * after 200 tries, so a long outage ends in a "failed" result and a short one is ridden out by retries.
 */
final class FaultyLogStore implements LogStore {

    private final LogStore real;
    private final Random random;
    private boolean checkFails;
    private int outageLeft;

    FaultyLogStore(LogStore real, long seed) {
        this.real = real;
        this.random = new Random(seed);
    }

    @Override
    public void create(long version, String content) throws IOException {
        if (outageLeft > 0) {
            outageLeft--;
            throw new IOException("injected: log unavailable, version " + version);
        }
        double pick = random.nextDouble();
        if (pick >= 0.98) {
            outageLeft = random.nextInt(400);
            throw new IOException("injected: log unavailable, version " + version);
        }
        if (pick < 0.15) {
            checkFails = random.nextDouble() < 0.3;
            throw new IOException("injected: failed before writing version " + version);
        }
        if (pick < 0.30) {
            real.create(version, content);
            checkFails = random.nextDouble() < 0.3;
            throw new IOException("injected: failed after writing version " + version);
        }
        if (pick < 0.45) {
            try {
                Thread.sleep(random.nextInt(5));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("interrupted", e);
            }
        }
        real.create(version, content);
    }

    @Override
    public long latestVersion() throws IOException {
        if (checkFails) {
            checkFails = false;
            throw new IOException("injected: could not read the log");
        }
        return real.latestVersion();
    }

    @Override
    public String read(long version) throws IOException {
        return real.read(version);
    }
}
