package minilake.storage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.util.concurrent.Future;
import java.util.concurrent.Executors;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.List;
import java.util.ArrayList;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
abstract class LogStoreTest{

  @TempDir Path table;

  abstract LogStore newStore() throws Exception;

  @Test
  void sixteenThreadsOnlyOneWinnerFifteenLosers() throws Exception{
    LogStore log = newStore();
    ExecutorService executor = Executors.newFixedThreadPool(16);
    try{
    for(int j = 0; j < 1000; j++){
      int version = j;
      CountDownLatch latch = new CountDownLatch(1);
      List<Future<String>> futures = new ArrayList<>();
      for(int i = 0; i < 16; i++){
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
      for(Future<String> future : futures){
        try{ 
          String result = future.get();
          winner = result;
          successes++;
        }
        catch(ExecutionException e){
          assertInstanceOf(FileAlreadyExistsException.class, e.getCause());
          failures++;
        }
      }
      assertEquals(15, failures);
      assertEquals(1, successes);
      assertEquals(winner, log.read(version));
    }
    }finally{
      executor.shutdown();
    }

  }

}
