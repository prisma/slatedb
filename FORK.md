# Prisma's SlateDB fork

This is [Prisma Streams](https://github.com/prisma/streams)' fork of
[slatedb/slatedb](https://github.com/slatedb/slatedb). It exists so Streams can ship
fixes it depends on before upstream releases them. Every change here is meant to go
upstream; nothing in this fork is Prisma-only code.

## Branches and tags

| Ref | What it is |
|---|---|
| `main` | upstream `main` plus the fork's docs commits: this file and `fork/sync.sh` |
| `streams` | `main` plus the patches below, one commit per patch, each naming its upstream PR or issue |
| `streams-YYYYMMDD-<sha>` tags | every revision Streams has pinned (Streams' `Cargo.toml` pins one of these revs): a `streams` revision, or, while later `streams` patches are not yet measured in Streams, an earlier `streams` revision plus the newer patches Streams needs and this file (`streams-20261130-acf0105`: patches 1-10 and 13; `streams-20261130-0c76379`: patches 1-10, 13 and 14; `streams-20261208-*`: patches 1-10 and 13-15; none with 11 or 12) |

Upstream PR creation is limited to collaborators, so new patches are proposed upstream as
issues that link to the commit on `streams`. Existing PRs stay open and link here.

## Patches carried

| # | Patch | Upstream | Why Streams needs it |
|---|---|---|---|
| 1 | Collect the last compacted L0 SST on a database with no live L0s | [PR #2190](https://github.com/slatedb/slatedb/pull/2190) | The compacted-SST GC never deletes the L0 consumed by the last compaction while a tree has no live L0s, so quiet shard logs (and the queue collector's passes) leave an unreferenced SST in object storage indefinitely. |
| 2 | Reject a submitted compaction that shares a source or destination with a live one | [PR #2191](https://github.com/slatedb/slatedb/pull/2191) | Streams' queue collector submits compactions through `Admin::submit_compaction`; one landing beside the scheduler's own job into the same sorted run panicked the compaction worker and crash-looped the shard. Streams also carries an equivalent guard in its own scheduler wrapper (`compaction_guard.rs`), which can go once this is merged. |
| 3 | Fail fencing init after bounded consecutive CAS conflicts | [PR #2010](https://github.com/slatedb/slatedb/pull/2010), issue [#1970](https://github.com/slatedb/slatedb/issues/1970) | An opener racing a live incumbent's write cadence loses every fencing round forever; Streams needs a typed failure to apply a holdoff instead of burning the whole timeout. |
| 4 | Fetch a range's uncached blocks in one GET | issue [#2211](https://github.com/slatedb/slatedb/issues/2211) (PR creation is limited to collaborators) | With a cache under pressure, one read-ahead window split into a GET per gap between cached blocks (measured 2/38/94 GETs for three identical scans; 1 each with the patch). Streams' telemetry scans hit this after the move to upstream `main`. |
| 5 | `Settings::point_lookup_parallelism` bounds the point-lookup lookahead | issue [#2213](https://github.com/slatedb/slatedb/issues/2213) (PR creation is limited to collaborators) | Since #2039 a point lookup initializes up to four older sources at once and drops them on a hit, but their reads finish as detached cache loads with no counted miss. Streams' telemetry DBs (many small L0s, recent keys) went from 1.00 to 1.39 GETs per miss, +11% cost per small tenant; Streams sets the setting to 1 for them. |
| 6 | An explicit WAL flush writes only the WALs frozen by its call | issue [#2215](https://github.com/slatedb/slatedb/issues/2215) (PR creation is limited to collaborators) | Since #2084 `flush()` freezes the current WAL and the flush task froze it again, so a write appended in between cost its own WAL object. Streams' group-commit pump measured 21-24 WAL PUTs per 20 flushes under CPU load (exactly 20 on v0.15). |
| 7 | A clone can hold initial rows as its own L0 table from the moment it is initialized (`CloneBuilder::with_initial_rows`) | issue [#2239](https://github.com/slatedb/slatedb/issues/2239) (PR creation is limited to collaborators) | Streams splits a shard by projected clones of a checkpoint and seeds each child with its own bookkeeping rows at initialization, instead of opening each child as a writer inside the split's pause (about 24 sequential round trips of a ~50-round-trip pause). |
| 8 | A fresh clone writes its final checkpoint on its source through the manifest it already loaded | issue [#2240](https://github.com/slatedb/slatedb/issues/2240) (PR creation is limited to collaborators) | About three sequential round trips per clone inside a split's pause, and more in a merge, whose union clone writes a final checkpoint per source. |
| 9 | Validate writer ownership after WAL replay | [PR #2231](https://github.com/slatedb/slatedb/pull/2231) (merged upstream after this fork's base; dropped at the next sync) | Streams' split recovery decides a source's fate (roll back or forward) only after its open fenced that source. Without the patch, an opener whose epoch is taken during WAL replay could still return a `Db`; with it, the open fails `Fenced` and the claimant retries instead of deciding on a stale open. |
| 10 | A clone refuses a source's WAL only for a record above the source's last L0 sequence number (`WalAdmin::is_empty_above_seq`; `validate_no_data_wal` passes the source manifest's `last_l0_seq`) | issue [#2263](https://github.com/slatedb/slatedb/issues/2263) (PR creation is limited to collaborators) | Fixes known issue K1 on the validation side. A checkpoint of everything taken just after a write can name a WAL above its replay point whose records are all in L0 already; replay skips them, but the projected or union clone refused them. Streams' split and merge clone such checkpoints right after quiescing the source: under CPU load 2 in 36 merges rolled back on this refusal, every refused record at or below `last_l0_seq`. A record above it is still refused. |
| 11 | A memtable inserts a write batch through a skip-list finger (`KVTable::put_sorted`): each insert starts where the previous one ended, not at the head. `crossbeam-skiplist` 0.1.3 is vendored in `vendor/crossbeam-skiplist` with `SkipMap::with_finger` | none yet: an upstream issue awaits the owner's OK (PR creation is limited to collaborators; upstream would also need the finger in `crossbeam-skiplist`) | slate-temporal's bucket-first key layout (256 buckets) spreads each commit's keys across the memtable. Its S2 workload then spent 0.0223 cores in `search_position` under `write_entries_to_memtable`, up from 0.0125, mostly cache misses. On a synthetic generator shaped like S2, the finger saves 41 to 44 ns per row (-14% to -20%) at 50,000 and 200,000 entries, in the bucket-first and the old time-ordered layout alike. It does not close the gap between the layouts. A one-row batch costs 8 to 13 ns more. Streams' own batches may gain too, since one commit holds many streams' records. |
| 12 | `Db::request_wal_flush`: a WAL flush that freezes the WAL at the flush task's turn, as `flush()` did before #2084 (`WalWriter::request_flush`; `flush()` does not change) | none yet: an upstream issue awaits the owner's OK (PR creation is limited to collaborators) | slate-temporal's group-commit pump keeps one WAL flush in flight. Since #2084 `flush()` freezes the WAL at the call, so writes that arrive while the flush waits for the flush task go to the next flush (patch 6). At 400 Workflow Executions a second on one vCPU, the durable wait was 42% longer than on 0.15 (62.4 against 44.0 ms); with the call it is 46.7 ms. At 400/s the pump writes 24% more WAL objects, because each cycle is shorter; at 500/s they are level. Streams' write path does not change unless it calls the method; Streams' group-commit pump could use it too. |
| 13 | A union clone loads its external databases' manifests concurrently: one task per external database in `create_clone_manifest`'s final-checkpoint loop, each loading that database's manifest and then writing its final checkpoints | issue [#2304](https://github.com/slatedb/slatedb/issues/2304) (PR creation is limited to collaborators) | Streams merges two shards by a union clone, and each split and merge cycle adds external databases to a leaf until compaction rewrites an ancestor's tables. At 20 ms per request the clone cost about 183 ms plus 110 ms per external database, all inside the merge's pause, where held writes wait. With the patch it measured 357-421 ms for 2-8 external databases. |
| 14 | Inside a writer's `Db::build`, the embedded compactor claims its epoch only on a manifest that still carries that build's writer epoch (`FenceableTransactionalObject::init_admitting` and `init_with_epoch_admitting`: an `admit` check before every claim attempt; `FenceableManifest::init_compactor_for`, called by `Db::build` with its writer fence's epoch). A standalone compactor claims as before | issue [#2307](https://github.com/slatedb/slatedb/issues/2307) (PR creation is limited to collaborators) | When two processes open one database as writers at once, the one that lost the writer fence still claimed the compactor epoch above the winner's, which fenced the winner's compactor; the task monitor then closed the winner's database, and the loser's fenced writer failed too. Streams opens a shard log from more than one place during a merge's recovery or a handoff, and the winner is the shard's serving engine, so the close reached in-flight appends and held requests. Found by reading the open path, reproduced red-first by a test of the interleaving. |
| 15 | A seeded clone clamps its seed L0 SST ULID timestamp to `core.max_l0_ulid_timestamp_across_trees()`, and `Admin::create_clone_builder_from_source` forwards `self.system_clock` to `CloneBuilder` | none yet: follows up on issue [#2239](https://github.com/slatedb/slatedb/issues/2239); an upstream issue awaits the owner's OK (PR creation is limited to collaborators) | When a source engine's `MonotonicClock` ticked ahead of wall time (burst L0 flushes or minor clock skew), `write_seed` minted the seed L0 ULID behind the source's watermark and `l0_ulid_cutoff` refused the clone with `InvalidClockTick`. Simultaneously, `Admin::create_clone_builder_from_source` dropped `Admin`'s `system_clock`, falling back to `DefaultSystemClock::new()`, which blinded Streams' `topology_clone_clock` DST (NEXT-WORK §19). |

Merged upstream and therefore no longer carried: [#2193](https://github.com/slatedb/slatedb/pull/2193) (zstd 0.14), [#2208](https://github.com/slatedb/slatedb/pull/2208) (flush retention boundary), [#1964](https://github.com/slatedb/slatedb/pull/1964) (yield points).

## Known issues (not patched)

Behaviour Streams works around rather than patches. Upstream issues cannot be opened from this fork
(issues are disabled here); each entry names the Streams test that reproduces it, so a pin that
changes the behaviour shows up as that test failing.

| # | Issue | Reproduced by | Streams' workaround |
|---|---|---|---|
| K1 | `create_checkpoint(CheckpointScope::All)` taken while writes are still buffered in the WAL writer leaves a data WAL above the checkpoint's replay point, so every projected (or union) clone of that checkpoint is refused (`InvalidCloneSourceWithWal`) until newer writes are flushed through a memtable. `begin_batch_writer_flush(true)` issues the WAL flush, then freezes the memtable stamped with `wal_observer.status().last_flushed_wal_id` from before that flush completes; the buffered writes land in the next WAL file while the memtable that holds them goes to L0. Openers are unaffected (replay skips entries at or below `last_committed_seq`), so this is checkpoint coverage, not durability. A later memtable flush plus a `Durable` checkpoint does not help (the memtable is empty). | Streams `keyspace::projection_tests::a_projected_clone_takes_buffered_writes_from_l0_and_refuses_one_above_it` (`src/keyspace_projection_tests.rs`; before patch 10 `..._is_refused_for_projection`, which pinned the refusal): writes left buffered (no background flush, default write options), `checkpoint(All)`, a projected clone is refused; with `flush()` first, the same clone succeeds. | Fixed by patch 10 (`streams` commit 2f12ec7) on the validation side: the clone refuses only a WAL record above the source manifest's `last_l0_seq`, the rule WAL replay applies. The checkpoint-side fix (stamp the frozen memtable after the WAL flush `begin_batch_writer_flush(true)` issues completes) was the rejected alternative: it adds a wait to the writer loop, and the validation was the inexact part. Before the fix Streams called `flush()` (a WAL flush) immediately before `create_checkpoint(All)`, which narrowed but did not close the window. |

## Bringing in upstream changes

Run `fork/sync.sh` (from `main`). It fetches upstream, rebases this branch's one docs commit
and then each `streams` patch onto upstream `main`, stops at the first conflict, and runs
SlateDB's lib tests. A patch that upstream merged is dropped automatically (its diff is empty
after the rebase); remove its row above in the same sync.

**Never move Streams' pin on SlateDB's tests alone.** Before Streams pins a new `streams`
revision, Streams measures it against the current pin on the same day, same machine:

1. the Streams commit gate (`scripts/gate.sh`) and every formal receipt re-recorded;
2. PACK-S-MUX-0200 and PACK-T-1000 (`bench/k2cost`), and the queue benchmark at 1x and 10x
   beside a co-tenant and at 100x alone (`bench/queues-cost`);
3. the new pin is adopted only if no figure is worse than the current pin's (cost per
   tenant-month, cost per million messages), outside run-to-run noise. A regression is
   attributed and fixed (here or in Streams) before the pin moves.

The 2026-10 move from the v0.15 pin to upstream `main` is the example: SlateDB's tests passed,
and Streams measured +12% cost per small tenant from telemetry cache behaviour on `main`; the
pin did not move until that was understood.
