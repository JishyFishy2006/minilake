package minilake.parquet;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import minilake.core.DataFiles;
import minilake.core.Event;
import org.apache.parquet.column.page.PageReadStore;
import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.example.data.simple.convert.GroupRecordConverter;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.io.ColumnIOFactory;
import org.apache.parquet.io.LocalInputFile;
import org.apache.parquet.io.LocalOutputFile;
import org.apache.parquet.io.MessageColumnIO;
import org.apache.parquet.io.RecordReader;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.StandardOpenOption;

/** Stores events in Parquet files, with one column per event field. */
public final class ParquetDataFiles implements DataFiles {

    // Delta timestamps are microseconds since 1970 in UTC.
    private static final MessageType SCHEMA = MessageTypeParser.parseMessageType("""
        message event {
          required binary id (STRING);
          required int64 time (TIMESTAMP(MICROS,true));
          required binary source (STRING);
          required binary type (STRING);
          optional binary payload (STRING);
        }
        """);
  private void syncDisc(Path path) throws IOException{
      try(FileChannel channel = FileChannel.open(
            path, StandardOpenOption.READ)){
        channel.force(true);
            }
    }
    @Override
    public void write(Path file, List<Event> events) throws IOException {
        SimpleGroupFactory groups = new SimpleGroupFactory(SCHEMA);
        // The default write mode, CREATE, refuses to replace an existing file.
        try (ParquetWriter<Group> writer = ExampleParquetWriter
                .builder(new LocalOutputFile(file))
                .withConf(new PlainParquetConfiguration())
                .withType(SCHEMA)
                .build()) {
            for (Event e : events) {
                Group row = groups.newGroup()
                    .append("id", e.id())
                    .append("time", ChronoUnit.MICROS.between(Instant.EPOCH, e.time()))
                    .append("source", e.source())
                    .append("type", e.type());
                if (e.payload() != null) {
                    row.append("payload", e.payload());
                }
                writer.write(row);

            }
            
        }
        syncDisc(file);
        syncDisc(file.toAbsolutePath().getParent());
    }

    @Override
    public List<Event> read(Path file) throws IOException {
        List<Event> events = new ArrayList<>();
        try (ParquetFileReader reader = ParquetFileReader.open(new LocalInputFile(file))) {
            MessageColumnIO columns = new ColumnIOFactory().getColumnIO(SCHEMA);
            PageReadStore rowGroup;
            while ((rowGroup = reader.readNextRowGroup()) != null) {
                RecordReader<Group> rows = columns.getRecordReader(rowGroup, new GroupRecordConverter(SCHEMA));
                for (long i = 0; i < rowGroup.getRowCount(); i++) {
                    Group row = rows.read();
                    events.add(new Event(
                        row.getString("id", 0),
                        Instant.EPOCH.plus(row.getLong("time", 0), ChronoUnit.MICROS),
                        row.getString("source", 0),
                        row.getString("type", 0),
                        row.getFieldRepetitionCount("payload") == 0 ? null : row.getString("payload", 0)));
                }
            }
        }
        return events;
    }
}
