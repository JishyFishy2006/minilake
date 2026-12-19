package minilake.core;

import java.nio.file.Path;
import java.util.List;
import minilake.parquet.ParquetDataFiles;

import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import minilake.parquet.ParquetDataFiles;


class AppendProcess {

  public static void main(String[] args) throws Exception{
    Path lake = Path.of(args[0]);
    int writer = Integer.parseInt(args[1]);
    Table table = Table.open(lake, "events", new ParquetDataFiles());
    for(int i = 0; i < 50; i++){
      int id = writer * 50 + i;
      table.append(List.of(TableTest.event(id)));
    }

    }


}
