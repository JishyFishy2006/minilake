package minilake.harness;

import java.io.IOException;
import java.util.Random;
import minilake.storage.LogStore;

/**
 * Wraps a log and, on each {@code create}, picks one of: work normally, fail before writing, write and then fail
 * (the writer is not told it worked), or wait a few milliseconds first. The picks come from the seed.
 * After a failed create, the next {@code latestVersion} sometimes fails too, so the writer cannot check
 * what happened: that is how "unknown" results arise.
 */
final class FaultyLogStore implements LogStore {

    private final LogStore real;
    private final Random random;
    private boolean checkFails;

    FaultyLogStore(LogStore real, long seed) {
        this.real = real;
        this.random = new Random(seed);
    }

    @Override
    public void create(long version, String content) throws IOException {
        double pick = random.nextDouble();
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
