# Coding standards

Rules for reviewing a change. Formatting and unused imports are checked by `./gradlew build`.

- An interface's Javadoc states every promise its implementations must keep.
- A new check, or a new way of reporting failures, comes with evidence in the PR that it goes red on a planted bug. Plant it in a throwaway clone and delete the failed runs afterwards.
- A fix for a bug the harness found adds it to the README's list, with its seed and regression test.
