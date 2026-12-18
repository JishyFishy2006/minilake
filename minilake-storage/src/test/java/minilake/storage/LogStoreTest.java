package minilake.storage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.nio.file.FileAlreadyExistsException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

abstract class LogStoreTest {

    abstract LogStore newStore() throws Exception;

    @Test
    void sixteenThreadsOnlyOneWinnerFifteenLosers() throws Exception {
        LogStore log = newStore();
        ExecutorService executor = Executors.newFixedThreadPool(16);
        try {
            for (int j = 0; j < 1000; j++) {
                int version = j;
                CountDownLatch latch = new CountDownLatch(1);
                List<Future<String>> futures = new ArrayList<>();
                for (int i = 0; i < 16; i++) {
                    int id = i;
                    String text = "writer" + id;
                    Future<String> future = executor.submit(() -> {
                        latch.await();
                        log.create(version, text);
                        return text;
                    });
                    futures.add(future);
                }
                latch.countDown();
                int successes = 0;
                int failures = 0;
                String winner = "";
                for (Future<String> future : futures) {
                    try {
                        String result = future.get();
                        winner = result;
                        successes++;
                    } catch (ExecutionException e) {
                        assertInstanceOf(FileAlreadyExistsException.class, e.getCause());
                        failures++;
                    }
                }
                assertEquals(15, failures);
                assertEquals(1, successes);
                assertEquals(winner, log.read(version));
            }
        } finally {
            executor.shutdown();
        }
    }

    @Test
    void onlyReadsFullyWrittenText() throws Exception {
        LogStore log = newStore();
        ExecutorService executor = Executors.newFixedThreadPool(2);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        try {
            int fiveMB = 5 * 1024 * 1024;
            String payload = "a".repeat(fiveMB);
            Future<String> writerFuture = executor.submit(() -> {
                log.create(0, payload);
                return payload;
            });
            Future<String> readerFuture = executor.submit(() -> {
                while (log.latestVersion() != 0 && System.nanoTime() < deadline) {}
                if (log.latestVersion() < 0) {
                    fail("writer never published version 0");
                }
                String text = log.read(0);
                return text;
            });
            String write = writerFuture.get();
            String read = readerFuture.get();
            assertTrue(write.equals(read), "reader saw a partial entry");
        } finally {
            executor.shutdown();
        }
    }
}
