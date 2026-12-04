# Storage formats

Every byte nanocode writes for a later process to read back belongs to a format family: a durable session's head (the JSON document a session store keeps for each session), a turn log row, a SQL schema, a backend checkpoint. From the nanocode 1.0 release on, these formats are frozen: a later build reads everything an earlier one wrote. This file says which families that covers, the rule every reader and writer follows, and the golden corpus of checked-in fixtures that checks it.

## Terms

- **Family**: one kind of persisted bytes with its own version marker, such as `durability_state` (the `format` byte of a session head) or `row_format` (the first character of a turn log row).
- **Version**: one value of a family's marker.
- **Layout**: an addition to the turn log, such as `paged_root` (an index of pages over a long log), that a writer adds on top of a row format. Each layout is a family with one version, written or not.
- **Registry**: [`bin/nanocode-sim/formats.txt`](../bin/nanocode-sim/formats.txt). `nanocode-sim --formats-corpus` writes it from the code (`bin/nanocode-sim/src/tidy_formats.rs`); each line is `<family> <version> <state>` (a row format line has no family and ends with a digest of its codec's source), and each `default <family> <version>` line names what the writer writes by default.
- **Release**: a nanocode-ts build `build-<short commit>` (see [RELEASE-CHAIN.md](RELEASE-CHAIN.md)).
- **Consumers**: the deployments that run nanocode in production, as the downstream list `NANOCODE_DOWNSTREAM` names them (`scripts/downstream.example` lists the public ones; AGENTS.md says how `scripts/check --downstream` reads it).
- **States**, in order: `unreleased` (no release reads it), `read <tag>` (release `<tag>` is the first that reads it), `read <tag> deployed <date>` (every consumer runs a release that reads it and has run it 24 h clean). Versions older than the first release the registry tracks, `build-de300ce`, name that release.
- **Frozen**: a version whose registry line reads `read <tag>`, with or without `deployed`. A version freezes at its first release, not at a nanocode release.

## The rule

1. Every reader from 1.0 on reads every frozen version, forever, with the same result. A frozen version is never removed, renamed or reinterpreted, and its marker never changes meaning.
2. A writer adds a version only behind the registry, reader first: a released build reads it (`read <tag>`), every consumer runs that reader 24 h clean (`deployed <date>`), then the default flips and a release follows. `nanocode-sim --tidy`, which `scripts/check` runs, refuses a default whose line is not deployed.
3. A writer never writes a version that a release some consumer runs can't read. A build may read a version newer than its own default and rewrite it at its default: today `durability_state 11`, which a release reads but no default writes, opens as 10 on a build whose default is 10. The golden corpus records such a reading (`opens as 10`), so it can't change unnoticed.
4. A new version gets a new marker value. Changing what an existing value means is a new version.

## Golden corpus

`bin/nanocode-sim/formats/` holds bytes written by each frozen version. The `formats` scenario of the deterministic simulator `nanocode-sim` reads them with the current reader; `scripts/check` runs it whenever a change touches a crate the scenario uses or a file under `bin/nanocode-sim`.

- `<version>-<digest>-<n>.rows` / `.expected`: turn log rows at each row format (`<digest>` is the registry's digest of the row codec's source, `<n>` the sample) and what the current reader decodes from them.
- `golden/<family>-<version>.fixture` / `.expected`: one fixture per frozen version of each family that `bin/nanocode-sim/src/formats/golden.rs` lists (`durability_state` and the families added after it), written by the sim's writer for that version, and the current reader's reading of it: everything the reader loads (operations, receipts, every payload record it resolves, by digest) and, for a session head, whether re-encoding it gives back the same bytes.
- `golden/claude_state-<version>.fixture`: a thread scope's turn log (rows and checkpoints) that a Claude agent wrote over 6 turns with a reopen, by the writer for that version; the reading reopens the session with the current default build, sends one more turn and records the fold's facts and decisions and the conversation that request carries. That mock calls a direct tool and never Code Mode, so version 2's code call pages are in `claude_code_calls` instead.
- `golden/claude_code_calls-<version>.fixture`: the same, written by a Claude agent running one Code Mode cell per turn (5 turns, each cell calling a host tool 3 times), so the checkpoint holds code call rounds, paged from version 2 on. The reading also hydrates the stored checkpoint whole, as a fork does, and records every code round. `claude_code_calls_reopened` is the same session reopened with `open_session` before its third turn, so the code rounds of the turns after the reopen are retained beside the earlier ones. The mutation `code_calls_dropped` makes the reader skip code rounds; its canary is caught.
- `golden/gatelog-1.fixture`, `golden/gatelog_log-1.fixture`, `golden/gatelog_shard-2.fixture`: the same two gate log sessions (plain and zstd gates, a compaction, chunked and repeated content, templates, values, thinking, and an external call left open), written through `nanocode-gates` into each layout's stored image: every gate, chunk row and template a `GateStore` keeps (`gatelog`), the append-only Postgres log's rows (`gatelog_log`, `SqlGates::log`), and a shard's segment tables with one segment spilled to packs (`gatelog_shard`, `ShardGates` over the simulator's SQLite and pack store). The reading reopens each session read-only and records its head, gates, live entries, open calls, chunk rows and template bodies, so all three readings agree. The mutation `gate_version_forgotten` makes the reader refuse gate record version 1; its canary is caught.
- `golden/row_sessions-1.fixture`: the SQLite tables a row store (`row_tail` 1) held after Claude, Codex and Antigravity runtimes wrote sessions through it (tool rounds, a steer, compactions, a fork, interrupted turns). The reading loads them, migrates every session into a gate log with `migrate_sessions`, checks a second migration writes nothing, crashes the migration before and after each of its writes and resumes it, requiring what a migration that never crashed holds, then opens each migrated session in a runtime and records its brief, lineage, resend and transcript. The mutations `migrate_record_first` and `migrate_reseeded` break the migration's crash safety; their canaries are caught.
- `golden/sql_schema-<component>.<count>.fixture`: what the migration runner sends a fresh database to run a component's first `<count>` migrations, in the SQLite dialect (Durable Objects) and the Postgres dialect (`nanocode-store-sql`), with each migration's column adoption. Every count is a version, the `nanocode_formats` version a database records, so a migration freezes when it lands: change a schema by appending a migration, never by editing, removing or reordering one. The gate log's components (`gatelog`, `gatelog_log`, `gatelog_shard`) are pinned like the rest.

The scenario fails when a frozen version has no fixture, when the current reader refuses a fixture or reads it differently from its `.expected` file byte for byte, and when a fixture's version is no longer in the registry. `nanocode-sim --formats-corpus` writes the fixtures that are missing and never rewrites one: a fixture is frozen with its version. The simulator's mutation `state_format_forgotten` breaks the reader so that it refuses `durability_state 8`, a frozen version; its canary job in `bin/nanocode-sim/cfo.sh` passes only when the scenario fails, which proves the gate catches a reader break. The mutation `migration_reordered` swaps a component's first two migrations in the runner, and its canary does the same for schemas.

To freeze a new version: record its first release where the family declares its releases (such as `STATE_RELEASES` in `crates/core/durability/src/state.rs`), run `nanocode-sim --formats-corpus`, and commit the new fixture with the registry change.

## What 1.0 freezes

1.0 counts two production backends: Postgres through `nanocode-store-sql`, and Cloudflare Durable Objects through nanocode-ts's Cloudflare adapter, whose SQLite storage runs the same SQL schemas in the SQLite dialect. The families they write and read:

| Family | Marker | Where |
| --- | --- | --- |
| `row_format` 1, 2 | first character of a turn log row (`a b P r p s`, or `w` for stamped) | `crates/core/turnlog/src/codec.rs`, `formats.rs` |
| turn log layouts | records and reserved host keys a layout adds; one opt-in bit each | `crates/core/turnlog/src/layouts.rs` |
| `durability_state` 4, 6 to 11 | `nanocode_durable_state.format` in a session head | `crates/core/durability/src/state.rs` |
| `row_tail` 1 | where the SQL row store (`RowStore`) keeps a session's newest records before it seals them into pages: a `tail` column | `crates/core/durability/src/row.rs` |
| payload records | record key prefix (`b3:`, `c:`) and value prefix (`=`, `%`, `^`, `&`) | `crates/core/durability/src/payload.rs` |
| SQL schemas | `nanocode_formats` row per component: its migration count | each component's `Schema` (`SCHEMA` or `SCHEMAS` on its store type), run by `migrate_format` in `crates/core/durability/src/sql.rs` |
| `claude_state` 1 to 3 | what the Claude writer adds: code call pages (2), an indexed fold (3) | `crates/backends/claude/src/formats.rs` |
| `gatelog` 1 | first byte of a gate record, and the `gatelog` component's migration count | `crates/core/gatelog/src/wire.rs`, `sql.rs`, `sqlite.rs`, `formats.rs` |
| `gatelog_template` 1 (unreleased) | a SQLite gate store's `mws_template` body that starts with byte 0, then the version, a dictionary id and a zstd frame of the template, checked against its digest on read. Raw JSON bodies read as before. Writers emit it only once `formats::DEFAULT_TEMPLATE` names it | `crates/core/gatelog/src/wire.rs`, `sqlite.rs`, `formats.rs` |
| `gatelog_log` 1 | the `gatelog_log` component's migration count, which `mws_log_claim` checks | `crates/core/gatelog/src/log.rs` |
| `gatelog_shard` 2 | the `gatelog_shard` component's migration count: segment tables and packs | `crates/core/gatelog/src/shard.rs` |
| `session_checkpoint` | `format` string `nanocode-session-checkpoint/1` | `crates/core/agent/src/session/contract.rs` |
| `antigravity_state` | `format` string `antigravity.v1` or `antigravity.v2` (paged contents) | `crates/backends/antigravity/src/durability.rs`, `pages.rs` |

## Migrate-only formats

The only durability design is gatelog + gates on every backend. Older formats below are migrate-only: their writers and readers are removed, and only the one-shot migrator for each retains enough to read old data on first open.

- **Partitioned PG gate layout** (`mws_head`, `mws_gate` partitioned by day, `mws_chunk` partitioned by day, `mws_template`; `gatelog` component): replaced by the append-only log layout (`SqlGates::log`: `mws_log`, `mws_log_base`, `mws_log_chunk`, `mws_log_owner`, `mws_log_template`; `gatelog_log 1`). The `gatelog` component's SQL schema stays frozen (its DDL remains in the migration so the partition-to-log migration can read old tables). The migration SQL in `log.rs` (`migrate_session`, `migrate_all`) reads old tables and copies rows to the log layout on first open. `PgLegacyMigrator` (in `gates::migrate`) converts sessions with only turn-log data (`nanocode_log`) to gatelog_log records.
- **OneLog** (`crates/runtime/agent/src/one_log`; SQLite turn-log tables `nanocode_log`, `nanocode_checkpoint`, `state_rows`): the original Durable Object durability. Replaced by gatelog + sole writer (`SqlGates::sole`). The OneLog-to-gatelog migration in nanocode-ts (`migrate_onelog` in `wasm.rs`) reads old turn-log facts through `OneLog::over` and writes them as gatelog records through `gates::migrate::migrate_facts`, verified by read-back. OneLog read paths remain for this migration; its writer is not used for new sessions.

The frozen gate log families are `gatelog 1`, `gatelog_log 1`, and `gatelog_shard 2`.

## Not frozen

- The local session store is the sole-writer SQLite gate log (`SqlGates::sole` over `nanocode-store-sqlite`, opened by `nanocode_agent_host::home_gates` in `<home>/gates.sqlite`): the CLI, nc-lite and the default store a native runtime opens in the Nanocode home (`RuntimeDefaults::default_gates`) all write it. Its tables are the `gatelog` component's SQLite schema, the same that Durable Objects run.
- The JSONL session journal (`crates/integrations/store-jsonl`: journal lines in `<home>/sessions`, `jsonl_archive`, indexes, summaries) is read only to migrate it. The first open of a home's gate log reads it through `JsonlStore::open_legacy` and moves its sessions into `gates.sqlite` (`nanocode_agent_host::migrate_journal`, which writes `gates.sqlite.migrated` when it is done); no product path writes it, and the simulator's `write_set --subject migrate_native` scenario writes old journals only to migrate them. Once a release that migrates has shipped, the journal's reader and the migration are deleted.
- The gate log's fold snapshot (`gatelog_snapshot` 1, `crates/runtime/gates/src/kept.rs`): a version byte, a blake3 digest of the rest, and the JSON of the backend fold's snapshot with the gate head (last gate, root, the head gate's check) it folds through, which a gate store keeps beside the session's gates (`GateStore::put_snapshot`; in SQLite a row of `mws_template` keyed `\0nanocode-snapshot\0<session>`) when it keeps snapshots: memory gates and the local home store (`nanocode_agent_host::home_gates`, `nanocode_store_sqlite::open`) do, and a sole-writer or append-only log `SqlGates` (Durable Objects, Vercel, Postgres) does only when its host opens it with `SqlGates::with_snapshots`, until `formats::DEFAULT_SNAPSHOT` names a version: the registry's `default gatelog_snapshot` line records it (`unwritten` until then), and `--tidy` refuses a default whose line is not deployed. A session writes it at a clean shutdown between turns, and only when its sealed body is smaller than the stored live gates it stands for. A reader uses it only when the head still matches and the digest checks, and otherwise folds the gate log. Its registry line is `unreleased`; it carries no 1.0 promise.
- The gate log's fold snapshot at version 2 (`gatelog_snapshot` 2, `crates/core/gatelog/src/wire.rs` `seal_snapshot`): the version byte, a codec byte (0 plain, or the compressed flag and the dictionary id), the same JSON compressed with the session's gate codec, and an xxh64 check of all of it seeded with the session key. Version 2 is what a session writes. A reader skips a version 1 body and folds the gate log. Its registry line is `unreleased`; it carries no 1.0 promise.
- The gate log's Code Mode cell journals (`gatelog_cells` 1, `crates/runtime/gates/src/cells.rs`): a version byte and the JSON of a session's journaled cells (each cell's `CellJournalUpdate`s since its header) and its stored values, which a gate store keeps beside the session's gates (`GateStore::put_cells`; in SQLite a row of `mws_template` keyed `\0nanocode-cells\0<session>`). A gate session rewrites it on each cell journal update; on reopen the gate leaves the open `exec` and `wait` calls to Code Mode's replay instead of writing an unknown outcome. Stores that keep none (Postgres, the append-only log, shared SQLite) write the unknown outcome as before. Its registry line is `unreleased`; it carries no 1.0 promise.
- The gate log's fold snapshot at version 3 (`gatelog_snapshot` 3, `crates/runtime/gates/src/kept.rs`): the frame of version 2 around a payload of the fold JSON's length (8 bytes, little endian), the fold JSON, and the session's live gates as `LiveContext::kept` writes them (the tool table it indexes, then each gate's kind, epoch, seq, turn, dictionary and entries). A reader that finds the tip at the snapshot's head rebuilds the live context from it instead of reading and decompressing every gate. A session leaves the live gates out when its tool tables differ from the one it indexes. Version 3 is what a session writes. Its registry line is `unreleased`; it carries no 1.0 promise.
- The gate log's fold snapshot at version 4 (`gatelog_snapshot` 4, `crates/runtime/gates/src/kept.rs`): the frame of version 2 around a payload of three parts. The first is the snapshot head's JSON (gate head, template, route, fold family, format, seq and blobs) behind its 8-byte length. Then comes a state byte with the fold state behind its length: 0 for the fold JSON, 1 for a packed fold. Last come the live gates of version 3. The Claude fold packs as its JSON without messages, then each message: its word marks, its JSON and the history index its first request builds (layout, word marks, cleared results, tool uses; the reader hashes the message again). A reader keeps each message's bytes and decodes one only when a request needs it. Version 4 is what a session writes. A reader skips a version 3 body and folds the gate log. Its registry line is `read build-6207f41`, the first nanocode-ts release that reads it; it carries no 1.0 promise.
- The gate log's fold snapshot at version 5 (`gatelog_snapshot` 5, `crates/core/gatelog/src/wire.rs` `SNAPSHOT_READS`, `crates/backends/claude/src/durability/fold.rs`): version 4's frame and payload, where the packed Claude fold may end with a wire seed after its messages: tag 3, then the seed behind its 8-byte length. The seed is the digest chain of the session's last request (`crates/backends/claude/client/src/wire_cache.rs` `Hashed::seed`): a tag byte 1, the number of messages it covers, an xxh64 over those messages' xxh64 checks, the chain's read and sent blake3 states, and the chain states at the request's cache breakpoints and at its latest 256-message mark. A session's first request adopts the chain instead of hashing every message only when the messages it is about to send fingerprint the same; otherwise it hashes them as before. Version 5 is what a session writes; a reader reads versions 4 and 5. A reader that does not know version 5 (build-6207f41) skips it and folds the gate log. Its registry line is `read build-5716e5d`, the first nanocode-ts release that reads it; it carries no 1.0 promise.
- The gate log's fold snapshot at version 6 (`gatelog_snapshot` 6, `crates/core/gatelog/src/formats.rs` `SNAPSHOT_READS`, `crates/backends/claude/src/durability/fold.rs`): version 5's frame and payload, where the packed Claude fold may hold a message as a slot of a cold block, the zstd frame of up to 64 KiB of message JSON the fold compressed while it ran, instead of its JSON. Tag 4 opens a block: its slot count, its JSON's length, the frame behind its 8-byte length, then for each slot the end of its JSON, its word marks, whether it sets an output config, its UTF-16 length and the tool results it answers (0 unknown, 1 none, 2 one hash, 3 a count and that many hashes). Tag 5 names a block an earlier tag 4 opened, by its order among them. Both then give the message's slot (2 bytes) and its history index behind its 8-byte length. A reader keeps the frames as they are and decompresses a block only when a request needs its bytes. A reader reads versions 4, 5 and 6; one that does not know version 6 (build-5716e5d) skips it and folds the gate log. Sessions write version 5 until every consumer runs a release that reads 6 (`formats::SNAPSHOT_WRITE`). Its registry line is `unreleased`; it carries no 1.0 promise.
- The local file turn log image (`nctlog01`). It keeps its own reader but carries no 1.0 promise.
- The Vercel adapter's carried seed batch (`vercel_carry` 1, nanocode-ts `src/vercel/Journal.ts`): the first SQL batch of a rotated Workflow run written as `{ c: [{ run, bytes, digest }...] }` in place of `{ g }` (the base91 of the compact-packed transactions). Each entry names one chunk of the Workflow stream `<run>_sqlcarry` of the run it lists: compact-packed SQL transactions, checked on read by its length and the base64url sha256 `digest`; the batch's transactions are the entries' chunks in order. `Journal.load(world, state)` fetches them before a cold open, and `Journal.read` throws `Journal.NotLoadedError` on a run it was not called for. Every reader reads it whatever the session's `gateLog.rotate.carry` says: the drive, rotation adoption and the `App` routes since nanocode-ts f3a7bcb, and `Reader.open` (with `world`) since nanocode-ts 8eef5b4; only the writer follows `gateLog.rotate.carry`, which is on by default since nanocode-ts 9ccaf61 (`carry: false` opts out; the first release with it is `build-b21fead`). Since nanocode-ts daef971 the writer lists only the run itself (the pruned replica's snapshot, written once to its own stream), so no run reads a finished run's stream, which Vercel deletes once the finished run's retention ends; the reader still follows entries that name earlier runs, as f3a7bcb's writer wrote them. State: `read build-6207f41` (the first release at or after 8eef5b4), not deployed. The default flipped in 9ccaf61 before any consumer ran that reader, against rule 2. No consumer writes a batch it can't read: the one that runs the Vercel adapter, durable-vercel, pins `build-bce3756`, which neither writes nor reads it, and the others (nanocode-site, gateway, swarms) don't run the adapter. A consumer that moves past 9ccaf61 gets the writer and its reader in one release, and once it has rotated a session it can't go back to a release before 8eef5b4 (setting `carry: false` until the new release has run 24 h clean keeps that rollback open). The line reads `deployed <date>` once durable-vercel has run such a release 24 h clean. The Vercel adapter is not a 1.0 backend, so it carries no 1.0 promise.
- The Vercel adapter's rotation pointer and self-contained seed (`vercel_rotation` 1, nanocode-ts `src/vercel/Harness.ts` and `Journal.ts`): inside its `nanocode.rotate` step a rotating run packs its pruned replica's snapshot (the chunk format of `vercel_carry`), starts the new run with `rotated.seed: { bytes, digest }` in its `run_created` config, and writes that chunk to the new run's own `<run>_sqlcarry` stream. Before its `run_completed`, whose output still carries `{ successor }`, it sets its run attribute `nanocode.successor` to the new run's ID with an `attr_set` event. `Harness.head` follows the attribute, which a World keeps with a finished run after it deletes the run's input, output, event payloads and streams (world-local's `runs.deleteDataMany` and zero retention keep `attributes`), and reads `output.successor` for a run without it. Adoption seeds from the run's own chunk when `rotated.seed` is there (with `gateLog.rotate.carry` the seed batch's `c` entry names that chunk, so it is written once), names its successor by the predecessor's attribute, and reads the predecessor only while the World keeps its data (`expiredAt` not passed): for the rotate step's output when the attribute is missing and to forward submissions stranded on it. Both are additions an earlier reader ignores: it follows `output.successor` and seeds from the predecessor, which works while the predecessor's data is kept. A run rotated by an earlier writer still adopts from its predecessor; when the World deleted that predecessor's data before the new run adopted it, the adoption fails with `whose data the World deleted before this run read it`. State: `read build-5716e5d`, not deployed; the writer and its readers land together in nanocode-ts 6e18e21, so no release reads one without the other. No consumer that runs the Vercel adapter runs it yet (durable-vercel pins `build-bce3756`). The Vercel adapter is not a 1.0 backend, so it carries no 1.0 promise.
- Caches a reader drops and rebuilds: fold snapshots (`DurableFold::FORMAT`), stored fold checkpoints (`nanocode_checkpoint`, board-fold checkpoints keyed by a source digest), the Claude root region (`NCROOT01`).
- Wire protocols between processes, which version themselves (`AgentEvent.protocol_version`).

## Gate log event page fields (unreleased)

New optional fact fields added for derive_events consumer fields.
See commit message for the full field list.
All carry serde(default) so existing facts deserialise unchanged.
Writers populate them in a follow-up change.

## ContextNotice and RunConfig event formats (unreleased)

- The gate log context.notice event (context_notice 1, crates/runtime/agent/src/gate_log.rs): a Marker::ContextNotice fact that carries the role, text and optional after_model_call_index of a context notice the agent runtime injected into the conversation. The gate log emits it as a context.notice agent event. Writers emit it only once context_notice names a released build; it is unwritten by default.
- The gate log run.started configuration event (run_config 1, crates/runtime/agent/src/gate_log.rs): a Marker::RunConfig fact that records the model, orchestration, transport, effort and websocket_url of a turn when it starts. The gate log emits it as a run.started agent event. Writers emit it only once run_config names a released build; it is unwritten by default.


## Session record families

### `gate_wakes` (version 1, unreleased)

Persisted as a gate-store record under key `nanocode-wakes:{session_id}`.
JSON schema:

```json
{
  "wakes": { "<key>": { "generation": "<u64>", "wake": "<Wake>", "heard": ["<RawValue>"] } },
  "next_generation": "<u64>",
  "version": "<u64>"
}
```

Each entry in `wakes` is a `StoredWake`: an armed wake with its generation
counter, the wake definition, and accumulated heard events.  `next_generation`
is a monotonic counter for wake generations.  `version` is a monotonic counter
incremented on every mutation, used with fenced writes to prevent concurrent
read-modify-write races.

### `gate_holds` (version 1, unreleased)

Persisted as a gate-store record under key `nanocode-holds:{session_id}`.
JSON schema:

```json
{
  "holds": { "<key>": { "call_id": "<str>", "tool": "<str>", "input": "<RawValue>", "card": "<RawValue>", "turn": "<str|null>", "resolved": "<bool>" } },
  "version": "<u64>"
}
```

Each entry in `holds` is a `HeldEntry`: an approval card held for the user to
answer, with the tool call that produced it.  `resolved` marks entries whose
answer has been recorded.  `version` works like gate_wakes's version.

