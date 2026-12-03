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
| `gatelog_log` 1 | the `gatelog_log` component's migration count, which `mws_log_claim` checks | `crates/core/gatelog/src/log.rs` |
| `gatelog_shard` 2 | the `gatelog_shard` component's migration count: segment tables and packs | `crates/core/gatelog/src/shard.rs` |
| `session_checkpoint` | `format` string `nanocode-session-checkpoint/1` | `crates/core/agent/src/session/contract.rs` |
| `antigravity_state` | `format` string `antigravity.v1` or `antigravity.v2` (paged contents) | `crates/backends/antigravity/src/durability.rs`, `pages.rs` |

## Not frozen

- Local stores: the JSONL session store (`crates/integrations/store-jsonl`: journal lines, `jsonl_archive`, indexes, summaries) and the local file turn log image (`nctlog01`). They keep their own readers but carry no 1.0 promise.
- The local gate file (`gatelog_file`, `crates/core/gatelog/src/file.rs`): one append-only file of checksummed frames per session, written by `nanocode_store_jsonl::LocalGates`. Its registry line gates its default like any other family, but it carries no 1.0 promise.
- The gate log's fold snapshot (`gatelog_snapshot` 1, `crates/runtime/gates/src/kept.rs`): a version byte, a blake3 digest of the rest, and the JSON of the backend fold's snapshot with the gate head (last gate, root, the head gate's check) it folds through, which a sole-writer gate store keeps beside the session's gates (`GateStore::put_snapshot`; in SQLite a row of `mws_template` keyed `\0nanocode-snapshot\0<session>`). A session writes it at a clean shutdown between turns; a reader uses it only when the head still matches and the digest checks, and otherwise folds the gate log. Its registry line is `unreleased`; it carries no 1.0 promise.
- The gate log's fold snapshot at version 2 (`gatelog_snapshot` 2, `crates/core/gatelog/src/wire.rs` `seal_snapshot`): the version byte, a codec byte (0 plain, or the compressed flag and the dictionary id), the same JSON compressed with the session's gate codec, and an xxh64 check of all of it seeded with the session key. Version 2 is what a session writes. A reader skips a version 1 body and folds the gate log. Its registry line is `unreleased`; it carries no 1.0 promise.
- The gate log's Code Mode cell journals (`gatelog_cells` 1, `crates/runtime/gates/src/cells.rs`): a version byte and the JSON of a session's journaled cells (each cell's `CellJournalUpdate`s since its header) and its stored values, which a gate store keeps beside the session's gates (`GateStore::put_cells`; in SQLite a row of `mws_template` keyed `\0nanocode-cells\0<session>`, in local gate files `<key>.cells` framed like a session record). A gate session rewrites it on each cell journal update; on reopen the gate leaves the open `exec` and `wait` calls to Code Mode's replay instead of writing an unknown outcome. Stores that keep none (Postgres, the append-only log, shared SQLite) write the unknown outcome as before. Its registry line is `unreleased`; it carries no 1.0 promise.
- Caches a reader drops and rebuilds: fold snapshots (`DurableFold::FORMAT`), stored fold checkpoints (`nanocode_checkpoint`, board-fold checkpoints keyed by a source digest), the Claude root region (`NCROOT01`).
- Wire protocols between processes, which version themselves (`AgentEvent.protocol_version`).
