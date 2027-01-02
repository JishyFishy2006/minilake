# Decisions

Architecture decisions for Minilake, newest last. Each entry records what was decided, the evidence behind it, and what we gave up.

---

## D1: Parquet library: parquet-java vs. Arrow Dataset

**Date:** 2026-10-24
**Status:** Accepted
**Task:** T0.3 (spike)

### Context

`minilake-parquet` must write and read Parquet data files. Minilake owns its storage layer (`LogStore` / `ObjectStore` in `minilake-storage`, with local and S3 implementations), so the Parquet library has to read and write bytes through our interfaces rather than doing its own file I/O. We also want to avoid pulling a Hadoop cluster stack into a small library.

Candidates:

- **parquet-java** (`org.apache.parquet:parquet-hadoop`), the reference Java implementation, used by Spark, Delta Lake and Iceberg.
- **Arrow Java Dataset** (`org.apache.arrow:arrow-dataset`), Arrow's dataset layer. The Java module is marked experimental and delegates to the C++ Arrow implementation via JNI.

### Spike

Test: `minilake-parquet/src/test/java/minilake/parquet/ParquetRoundTripTest.java`

Writes three rows of a three-column schema (`id int64`, `name string`, `score double`) with `ExampleParquetWriter` + `LocalOutputFile`, reads them back with `ParquetFileReader` + `LocalInputFile`, and asserts the rows match.

### Findings

1. **Round trip works.** parquet-java 1.18.0 writes and reads the file with local `java.nio` file I/O through `LocalOutputFile` / `LocalInputFile`, with no Hadoop `FileSystem` or `Path` in our code.

2. **Hadoop is required at compile time.** With only `parquet-hadoop` on the classpath, compilation fails:

   ```
   error: cannot access Path
       .builder(new LocalOutputFile(file))
   class file for org.apache.hadoop.fs.Path not found
   ```

   `ExampleParquetWriter.builder(...)` is overloaded on Hadoop `Path` and on `OutputFile`. javac needs the Hadoop class to resolve the overload, even though we never use it. `parquet-hadoop` declares Hadoop as *provided*, so it is not pulled in transitively.

3. **Hadoop is also required at runtime.** With `hadoop-client-api` alone the code compiles, but the test fails at runtime. `hadoop-client-runtime` is needed as well.
```
  > Task :minilake-parquet:test FAILED

ParquetRoundTripTest > writeThenReadThreeColumns(Path) FAILED
    java.lang.NoClassDefFoundError at ParquetRoundTripTest.java:65
        Caused by: java.lang.ClassNotFoundException at ParquetRoundTripTest.java:65

1 test completed, 1 failed
```

4. **Cost of the Hadoop dependency:**

   | Jar | Scope | Size |
   |---|---|---|
   | `org.apache.hadoop:hadoop-client-api:3.4.1` | `implementation` | 19 MB |
   | `org.apache.hadoop:hadoop-client-runtime:3.4.1` | `runtimeOnly` | 29 MB |
   | **Total** | | **~48 MB** |

   Both are Hadoop's *shaded* client jars. Hadoop's own dependencies are relocated inside them, so they do not leak conflicting versions of Guava, Jackson and similar libraries onto our classpath.

5. **parquet-java's own dependencies are small and self-contained:** `parquet-column`, `parquet-common`, `parquet-encoding`, `parquet-format-structures` (Thrift-generated file metadata) and `parquet-jackson` (shaded Jackson).

6. **Arrow Dataset (from documentation, not run):** experimental API that may change between releases. File I/O and decoding happen in native C++ via JNI, which means platform-specific native libraries, native memory that must be closed explicitly, and crashes that can take down the JVM. Its I/O goes through Arrow's C++ filesystems, not our `ObjectStore`.

### Decision

**Use parquet-java**, accepting `hadoop-client-api` (compile) and `hadoop-client-runtime` (runtime) as dependencies of `minilake-parquet` only.

### Reasons

- **Fits our storage abstraction.** `InputFile` / `OutputFile` are small interfaces we can implement on top of `ObjectStore`, so Parquet bytes flow through our local and S3 backends, our fault injection, and our tests. Arrow Dataset would bypass all of that.
- **Pure Java.** No native libraries, no JNI memory management, the same behaviour on every OS and in CI.
- **Mature and stable API**, and the same library real lakehouse formats (Delta, Iceberg) build on.
- **The Hadoop cost is contained.** The shaded jars avoid version conflicts, and Gradle module boundaries keep Hadoop inside `minilake-parquet`. `minilake-core` and `minilake-storage` never see it.

### Consequences and trade-offs

- About 48 MB of Hadoop jars ship with anything that includes `minilake-parquet` (the CLI and benchmarks).
- Hadoop types (`Configuration`, `Path`) appear in parquet-java's API. Rule: **no Hadoop types outside `minilake-parquet`**. Wrap parquet-java behind our own reader/writer interfaces.
- We use `PlainParquetConfiguration` instead of Hadoop `Configuration` wherever the API allows.
- Revisit if parquet-java completes its Hadoop-free work (ParquetConfiguration and the codec refactor). The Hadoop jars could then be dropped without changing our interfaces.

### Follow-ups

- **Compression:** the spike wrote uncompressed files. When choosing a codec (Snappy or Zstd), check whether extra codec libraries are needed on the classpath and re-run the round-trip test with that codec.
- **Implement `InputFile` / `OutputFile` over `ObjectStore`** when the S3 storage backend lands.

---

## D2: What minilake is, and the rules it follows

**Date:** 2026-12-13
**Status:** Accepted
**Task:** Planning

### Context

The first plan was a small version of Delta Lake with many features. We narrowed it to something that will be used: one place for other projects to send events, logs and agent runs. It suits data that is added and analysed. It does not suit data edited one row at a time, where Postgres or SQLite fits better.

### Data

- **Fixed envelope, free payload.** Every event has `id`, `time`, `source`, `type` and a JSON `payload` stored as text. The server fills in a missing `id` or `time`. A payload field can be promoted to its own nullable column; older rows stay empty there.
- **Simple `Row` objects, not Arrow.** D1 ruled out Arrow Dataset, the documented Java route from Parquet to Arrow. DuckDB reads our files, not our Java objects, so interop is unaffected.
- **Tables appear on the first trusted write.** Agents cannot create or delete tables.

### Commits

- **"Saved" means on disk.** Sync data files, the log file and its directory before confirming. Claim only what the harness tests: process crashes, not power cuts.
- **Group commit.** The server collects events for up to 1 second or 1,000 events, commits them together, then confirms. Without this, every event would become its own file.
- **Idempotent batches.** Each sender numbers its batches, and the number is stored in the same commit as Delta's `txn` action. A resent batch is recognised and ignored. Kafka is not needed for this.
- **One strict conflict rule set.** A delete conflicts with any concurrent append that could match it. A looser level can come later.
- **Coordination happens only in the log.** Servers keep no shared lock, so several can write to one table.
- **Refuse what we don't support.** Do not read tables above reader version 1. Do not write to tables above writer version 2, or to tables that use `delta.appendOnly` or column invariants.

### Agent safety

- **Keys decide the route.** Trusted keys write directly. Agent keys must stage.
- **The owner sets the checks,** per table: required fields, number range, maximum rows per write, unique ID. A rejection says which check failed and why.
- **Checks rerun if the table changed** between the check and the publish. Otherwise two writes could each pass a uniqueness check and create duplicates together.
- **Approval follows risk.** Additions that pass publish automatically. Deletes and undo wait for the owner to run `minilake approve <id>` in a terminal.
- **Undo removes one bad write,** not everything after it. Each staged write therefore gets its own commit, and compaction leaves agent-written files alone for 30 days.
- **Queries are limited from the first server version:** read-only, no files outside the lake, a time limit and a row limit. Treat stored payloads as untrusted text, since they may contain instructions aimed at an agent.

### Deletion and cleanup

- **Events are kept until deleted.** A delete hides rows at once. The old files are removed after 30 days, so it can be undone until then.
- **Vacuum removes only files older than 30 days,** and never files that a staged write refers to. A write still in progress looks the same as abandoned files. Staged writes older than 30 days cannot be published.

### Harness

- Start with appends and reads. Add deletes, compaction and vacuum as they are built, and change "every confirmed row is present" to "present unless deleted".

### What we gave up

- **Breadth.** Partitioning, the snapshot cache, S3 and most benchmarks move to later.
- **Latency.** A write can take about a second to confirm.
- **A second copy, for now.** Data lives on one disk until cloud backup exists, so minilake must not hold the only copy of anything important.
- **Immediate erasure.** Real GDPR erasure would also have to remove old versions, log statistics and backups. We can build towards it later.

---

## D3: Batch numbers, starting schema, and what a seed repeats

**Date:** 2026-12-13
**Status:** Accepted
**Task:** Spec for build steps 1 and 2

### Decision

- **Batch numbers cannot skip.** Each sender starts at 1 and goes up by one. A number already saved is reported as saved. A number beyond the next one is rejected, along with the number expected. This refines the idempotent batches in D2.
- **Tables start with only the five envelope fields.** Adding columns comes later.
- **A seed repeats the work and the injected faults, not the thread timing.** Every failed harness run therefore also saves its full history.

### Reasons

- If batch 5 could be saved before batch 4, a rule of "ignore anything up to 5" would silently drop batch 4.
- One fixed schema means only two column types to support at first: string and timestamp.
- Real threads and killed processes cannot be replayed exactly, so we should not claim it.

### What we gave up

- A sender can have only one batch in flight at a time. A project that needs more can use several sender names.
- A harness failure caused by timing may take several runs to reproduce.

---

## D4: JSON parser: Jackson

**Date:** 2026-12-16
**Status:** Accepted
**Task:** #7 (log replay)

### Decision

Use Jackson (`jackson-databind`) in `minilake-core` to read log entries, one line at a time, through its tree model (`ObjectMapper.readTree` and `JsonNode`).

### Reasons

- Java's standard library has no JSON parser.
- Jackson is widely used.
- The tree model reads an action without a class for each action type.

Gson was the alternative. The two were not benchmarked.

### What we gave up

- A new dependency in core.

## D5: Publish log entries with a hard link

**Date:** 2026-12-17
**Status:** Accepted
**Task:** #8 (atomic commit)

### Decision

`LocalLogStore` writes a log entry to `_delta_log/<uuid>.tmp`, syncs it, then publishes it under its version number with a hard link (`Files.createLink`), and removes the temporary name. After the link it syncs `_delta_log`, the table directory and the lake directory. `ParquetDataFiles` syncs each data file and its directory before `write` returns.

### Reasons

- The link fails if the version already exists, so exactly one writer wins.
- The content is written and synced before the entry gets its real name, so a reader never sees half of it.
- A `.tmp` name does not look like a log entry, so readers ignore it.
- It needs no new dependency.

### Alternatives

- **Plain write:** overwrites an existing entry.
- **Exclusive create:** does not overwrite, but the file exists before its content does.
- **`rename`:** replaces an existing entry.
- **`rename` with `RENAME_NOREPLACE`:** does not replace, but is Linux-only and needs filesystem support. Could be revisited.

### What we gave up

- The filesystem must support hard links.
- A crash can leave a `.tmp` file behind (#21).
- The syncs are checked by review, not by a test, and power cuts are not claimed (D2).
- If a directory sync fails after the link, the entry is visible. `append` finds it and reports the batch saved, although a power cut could still lose it. D2 claims only process crashes (#11).

## D6: The 1,000-seed harness run is a nightly CI job

**Date:** 2026-12-30
**Status:** Accepted
**Task:** #13 (prove nothing was lost)

### Decision

A nightly CI job runs 1,000 seeds. It is not part of the test suite, and it does not run on every PR. #15 builds the job. Each PR runs 50 seeds instead, which takes about two minutes on GitHub.

### Reasons

- As a normal test, it would make every run of the test suite much longer. 1,000 seeds take about 12 minutes in one process on the owner's machine.
- As a command run by hand, it could be forgotten.
- On every PR, the wait would add up on days with several PRs.

### What we gave up

- A bug that only the long run finds can reach `main`, and shows up the next night.

### Revisit when

More people work on minilake. Running it on each PR would then be worth the wait.

## D7: Every harness run kills writers, timed by attempt

**Date:** 2026-12-30
**Status:** Accepted
**Task:** #14 (kill writers mid-write)

### Decision

- Every writer is its own process, in every run. Each run aims to kill one or two of the three with `SIGKILL`.
- A kill comes up to 30 ms after a randomly chosen attempt starts, not after a random time.
- A writer notes "started" before each append and the outcome after it. A start with no outcome counts as `unknown`.

### Reasons

- One kind of run means every check covers kills, with no second mode to maintain.
- A writer's first append is far slower than the rest, because Java is still loading classes. Kills at a random time from the start nearly all hit batch 1, before anything was written.
- A killed writer cannot say what happened, so the harness must not guess: the batch may or may not be saved.

### What we gave up

- Runs are slower, since each one starts three Java processes: about 1.5 seconds a seed on the owner's machine, so D6's 1,000 seeds take about 25 minutes instead of 12.
- The seed picks how many writers are killed (w0, or w0 and w1) and at which attempt, but not the exact moment (D3). A writer that finishes first escapes its kill.
- `SIGKILL` leaves the operating system running, so this proves nothing about power cuts (D2).
