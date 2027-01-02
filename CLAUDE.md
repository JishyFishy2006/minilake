# Minilake

A self-hosted database for events, logs and agent runs. Any project can send it data, nothing it confirms is lost, and AI agents can use it safely. Tables are a strict subset of Delta Lake (reader 1 / writer 2), so DuckDB can query them.

It is a learning and portfolio project: the owner must be able to explain every part of it.

## Status

Done: Gradle skeleton with six modules, CI with a format check, and a Parquet round-trip spike that chose parquet-java (D1). Core can create a table, append events with all-or-nothing commits, and read it at the latest or any older version; DuckDB reads its tables. Several writers can append at once, resent batches are recognised, and a commit with an unclear result is reported as unknown. The harness runs writers (each its own process, some killed mid-append) and readers under injected log failures with `./gradlew :minilake-harness:run --args="--seeds 20"` and checks that nothing confirmed was lost or duplicated, no event appears that nobody sent, every batch is all there or all missing, every read matches one complete version, no batch is in the table after only failed attempts, and versions have no gaps. CI runs 50 seeds on every PR, and 1,000 seeds plus the killed-writer test every night; a failed run is kept as a download. The CLI and bench modules hold only a placeholder test.

Build order. Finish a step's proof before starting the next one:

1. **Table**: create, append, read, read an old version. Proof: DuckDB reads a table minilake wrote.
2. **Harness**: competing writers, duplicate protection, injected crashes. Proof: kill a writer mid-write and lose nothing confirmed.
3. **Server**: HTTP append and query, batching, Docker. Proof: two servers share one table.
4. **Agent safety**: keys, staging, checks, approvals, undo. Proof: an agent's bad write is rejected with a reason it can act on.
5. **Housekeeping**: compaction, vacuum, checkpoints, delete by filter. Proof: the harness stays green with all of them running.

Later: cloud backup and S3, per-agent query rules and a query log, immediate GDPR-style erasure, Kafka as an event source, partitioning, snapshot cache, running the harness against delta-rs.

Read `docs/decisions.md` before designing or changing behaviour: it holds the rules for commits, staging, deletion and queries, and why each was chosen. Record new decisions there.

## Working here

- **Minimal code.** The owner reads every line. Aim for PRs that can be read in one sitting, and split the ones that can't.
- **Ask who writes it.** The owner picks, task by task, whether to write the code or hand it over. When they write it, guide with hints and review; give the full solution only when asked.
- **Flag what is worth hand-coding.** Before starting a task, say whether it teaches a core database idea and recommend the owner writes it if so, with the reason. The main ones: log replay, the atomic commit, the retry and conflict check, duplicate detection, and the harness's checks. Label those tickets `ready-for-human`.
- **Teach what you build.** After writing code, explain in plain English what it does, why it works, and what would break without it, pointing to the lines that matter. Link one or two good resources for the idea behind it, opened first to confirm they cover it. Put the same explanation in the PR.
- **Code arrives by PR.** Work on a branch; the owner reviews and merges.
- **Test first**, aiming for 80% line coverage of real logic. A crash or race test is worth more than the number.
- **Hadoop types stay inside `minilake-parquet`.**
- **The repo is public.** Keep details of the owner's machines and network out of it.

## Toolkits

The owner wants to get fluent with Matt Pocock's skills, ponytail and ECC. When one fits the moment, name it and say in a line why. Use this one tool per job; add an ECC tool only where the table has a gap.

| Moment | Use |
|---|---|
| Sharpen an idea | `/mattpocock-skills:grill-with-docs` |
| Turn a plan into tickets | `/mattpocock-skills:to-spec`, then `/mattpocock-skills:to-tickets` |
| Design an interface | `mattpocock-skills:codebase-design` |
| Settle a question by running code | `mattpocock-skills:prototype` |
| Check facts in primary sources | `mattpocock-skills:research` |
| Build a ticket | `/mattpocock-skills:implement`, which drives `mattpocock-skills:tdd` |
| Keep code small | `ponytail:ponytail` |
| Review a PR | `ponytail:ponytail-review` |
| Hunt for swallowed errors in commit or storage code | `ecc:silent-failure-hunter` agent |
| Chase a hard bug | `mattpocock-skills:diagnosing-bugs` |
| Walk through unfamiliar code | `ecc:code-tour` |
| Write the Docker setup (step 3) | `ecc:docker-patterns` |
| Review agent access (step 4) | `ecc:agent-security-hardening` |
| Learn a concept | `/mattpocock-skills:teach` |
| Look back after a step | `/mattpocock-skills:retro` |

Entries starting with `/` only run when the owner types them, so suggest the exact command.

## Agent skills

### Issue tracker

GitHub Issues, through the `gh` CLI. Issues are public. See `docs/agents/issue-tracker.md`.

### Triage labels

The five default labels. `ready-for-human` marks tickets the owner will write. See `docs/agents/triage-labels.md`.

### Domain docs

Single-context: `GLOSSARY.md` at the root, decisions in `docs/decisions.md`. See `docs/agents/domain.md`.
