# Minilake

Minilake saves events, logs and agent runs in a table on disk. It is a Java library that several programs can write to at once, and its tables follow the [Delta Lake](https://delta.io) format, so DuckDB can query them.

It is a learning project at an early stage. The table works and is tested under failures. There is no server, command-line tool or published package yet.

## Try to break it

The harness attacks a table and then checks whether any promise below was broken. You need Git, Java 17 or newer, and macOS or Linux.

```sh
git clone https://github.com/JishyFishy2006/minilake.git
cd minilake
./gradlew :minilake-harness:run --args="--seeds 20"
```

The first run also downloads Gradle, the libraries and, if you don't have it, Java 21. After that, each seed takes a second or two. It prints each seed as it starts. When every promise holds, it ends with:

```
20 seeds run, 0 failed
```

Each seed is one run with its own set of faults:

- Three writer processes and two readers share one table.
- Saving to the table's log fails or stalls at random, sometimes after the save has already worked.
- One or two of the writers are targeted to be killed partway through a write.

A failed seed prints its number, what went wrong and where its history is saved. To run only seed 42 again, use `--args="--seeds 1 --from 42"`. This repeats the same work and faults but not the exact timing, so a failure may take a few tries to come back.

## What it guarantees

- **Saved means saved.** Once a write is confirmed, its events stay in the table even if the program crashes.
- **All or nothing.** A batch of events is saved completely or not at all.
- **Safe to send again.** Each sender numbers its batches, so sending the same batch twice stores it once.
- **Honest about doubt.** If minilake can't tell whether a batch was saved, it says so, and you send the batch again.
- **Steady reads.** A read sees one complete version of the table, the latest or an older one, while others keep writing. Open the table again to see what they have added.

## What it doesn't

- **Power cuts.** The harness kills programs, not the whole machine. Minilake asks the disk to store data before confirming it, but that isn't tested.
- **Lost disks.** There is one copy of the data, on one disk. Don't keep your only copy of anything important here.
- **Deleting or editing events.** Neither exists yet.
- **Long histories.** Every read goes through the whole log from the start, so reads slow down as it grows.

## What has been proven

GitHub runs 50 seeds on every pull request, and 1,000 seeds plus a killed-writer test [every night](https://github.com/JishyFishy2006/minilake/actions/workflows/nightly.yml). A failed run is kept there as a download. A separate test has DuckDB read a table that minilake wrote.

Each of the harness's checks is itself tested with a bug planted for it to catch. Passing runs mean no broken promise was found, not that none is possible.

**Real bugs found by the harness:** none so far.

The reasons behind the design are in [docs/decisions.md](docs/decisions.md).
