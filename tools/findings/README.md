# Library findings

Each finding is a behaviour of a CRDT library that a simple benchmark does not show,
but that changes a result of the divergence sweep. Each finding has a probe that
anyone can run again. A probe calls the library directly and uses no Replicant code,
so the claim is about the library and not about Replicant. Each probe pins the exact
version of its library.

Run all probes:

    just findings

This builds the probes first, and then runs them one at a time. It writes one CSV
for each probe, and `meta.json` with the date, the host, the Replicant commit, the
library versions, and the SHA-256 of the trace, to `results/findings/<date>/`. The
probes measure time, so run nothing else on the host, and do not compile, while
they run. To run one probe:

    cargo run --release --manifest-path tools/findings/Cargo.toml --bin <probe>

Most probes use the B4 paper of crdt-benchmarks (`traces/editing-traces/automerge-paper.json.gz`,
104,852 characters and 259,778 transactions). See `docs/replay.md` for how to get the
trace. Give another path as the first argument.

## Findings with a probe

The expected results are from Artemis (macOS, aarch64) on 2026-11-07. On another host
the times change, but the ratios must stay about the same. If a ratio changes much,
the finding no longer holds for that version.

### `automerge-sync-state`: the sync state at a reconnect sets the cost of the heal

Automerge 0.12.0. Two documents load the paper and sync. Each inserts one character,
and the two sync again. The sync state before the second sync is one of:

| Mode | What it keeps | Heal | Of which generate |
|---|---|---|---|
| `Kept` | All state in memory | 187-195 ms | 133-143 ms |
| `Persisted` | `sync::State::decode(&state.encode())`: the shared heads only | 52-55 ms | 0.1 ms |
| `Fresh` | Nothing: a first contact | 622-645 ms | 568-592 ms |

Why: when both sides start a sync at the same time, the last `have` that each side
receives has an empty `last_sync`. A kept state holds that `have`, so the first
generate of the heal tests all 259,778 changes against its bloom filter. A persisted
state does not hold it.

Effect on Replicant: the replica now treats an unblock as a reconnect, and keeps only
the persisted state (`CrdtAdapter::sync_reconnect`).

### `automerge-apply-cost`: one change costs more to apply on a long history

Automerge 0.12.0. A target applies 20 changes of one character each, one at a time,
with `load_incremental`, at each of five positions (the start, 25%, 50%, 75%, and
the end of the text):

| Document | Changes in history | Mean time of one apply |
|---|---|---|
| `paper` | 259,779 | 15.3-16.2 ms at every position |
| `small` (100 characters) | 1 | 0.017-0.019 ms at every position |

The position of the change does not change the time.

Why: the apply walks the operations of the document (`BatchApply::apply`, and
`ChangeGraph::remove_ancestors` in a profile). This is the same mechanism as the
regression in Automerge JS 3.x, which applies updates one at a time.

Effect on Replicant: most of the 54 ms Automerge heal of one op per side is two such
applies. Every Automerge heal on the paper has this floor.

### `yrs-random-insert`: inserts at random positions get slower as they add up

Yrs 0.28.1. 10,000 inserts of one character at random positions, in blocks of 2,000:

| Document | Mean time of one insert, by block (ms) |
|---|---|
| `paper` (built from its history) | 0.029, 0.048, 0.065, 0.089, 0.103 |
| `one-insert` (the same text, inserted at once) | 0.005, 0.014, 0.030, 0.046, 0.064 |

Why: the time grows in both documents, so the cause is the random inserts, not the
history. The history adds a base cost. A random insert probably splits a block, and
Yrs walks the blocks to find an index. That cause is not confirmed.

Effect on Replicant: the divergence phase of a Yrs `random_position` cell at 10⁵ ops
takes about 6 minutes on the docker lane. This time is outside the heal window.
For comparison, the same inserts cost about 0.011 ms in Automerge and 0.001 ms in
Loro, and the cost did not grow (measured with Replicant's adapters).

### `loro-peer-probe`: some pairs of peer ids make a merge about 400 times slower

Loro 1.17.1 (1.21.3 has a fix). A separate crate:
[`tools/loro-peer-probe`](../loro-peer-probe/). Two
documents each insert 10,000 characters at position 0 with no sync, and then each
imports the other's update. Each import takes about 10 ms or about 4,300 ms, and the
result is fixed for each pair of peer ids. In 12 random pairs, 10 of 24 imports were
slow. It is not which id is lower.

Why (found 2026-11-21, after this probe): every import replays the inserts of both
peers. In `CrdtRope::insert`, the branch that is replayed second scans past the other
branch's run once per insert if its peer id is larger, which gives 10⁸ scan steps
instead of 10⁴. Which branch is replayed second comes from the iteration order of a
hash map in `DagCausalIter::try_new`, not from the ids themselves. A model of that
order predicts all 42 imports of the probe's 21 pairs. A one-line fix that sorts the
replay order, so that the larger peer is always replayed first, is on the branch
[`fix/deterministic-replay-order`](https://github.com/exokernel/loro/tree/fix/deterministic-replay-order)
of the fork exokernel/loro. With it, every pair is fast and the merged text does not
change.

Fixed upstream: Loro merged the commit on 2026-11-23 in loro-dev/loro#1336, which
replaced our PR #1328 (issue #1327). #1336 also orders the nodes that become ready
during the replay. We ran the probe again on 2026-12-26 with loro 1.21.3, which has the
fix. All 42 imports were fast: 0.6 to 1.6 ms for 1,000 characters, and 6.4 to 10.8 ms
for 10,000.

Effect on Replicant: `same_region` cells on Loro give two or three clusters of times.
With seeded ids, the same repetitions are slow in every contested cell, so the slow
path belongs to the id pair. One repetition was slow only in the cells that start
empty. In the paper cells, that repetition also had a writer that continued the
baseline author's history (a fault fixed later), so the archive cannot tell whether
the document or the author matters. See `data/divergence-grid-2026-11-07/`.

### `automerge-sibling-order`: concurrent inserts at one position go greatest op ID first

Automerge 0.12.0. This finding does not change a result of the sweep. It checks a
claim of the thesis proposal. The binary format spec does not give the rule. It
refers to the reference implementation.

Two or three replicas fork a base document with the text "The cat". Each inserts
one character at index 4, so each insert has the space as its reference element.
Each replica has an explicit actor ID, and puts values on a map key before its
insert to set its counter. The probe merges in each order, gives the changes to an
observer document in each order (one `apply_changes` call for each replica, and one
call for all), and saves and loads the first merge. All texts in a case are equal:

| Case | Inserts (counter@actor byte) | Merged text |
|---|---|---|
| 1 | A `q` 10@02, B `l` 9@01 | `The qlcat` |
| 2 | A `q` 10@01, B `l` 9@02 | `The qlcat` |
| 2b | A `q` 14@01, B `l` 9@02 | `The qlcat` |
| 3 | A `q` 9@02, B `l` 10@01 | `The lqcat` |
| 4 | A `q` 9@02, B `l` 9@01 | `The qlcat` |
| 4b | A `q` 12@02, B `l` 12@01 | `The qlcat` |
| 5 | A `q` 9@01, B `l` 9@02 | `The lqcat` |
| 6 | A `q` 9@01, B `l` 10@02, C `x` 9@03 | `The lxqcat` |

The rule: the sibling with the greatest op ID comes first, nearest the reference
element. An op ID compares by counter first, then by actor ID bytes (cases 2 and 3:
the counter wins against the actor). This is the Lamport-timestamp RGA of Kleppmann
and Beresford's JSON CRDT paper.

Why, from the source of 0.12.0 (crates.io, VCS commit `37545d0d`):

- `src/op_set2/change/batch.rs`, `Untangler::untangle_inserts` (lines 152-169). A
  remote apply walks the ops of the list in document order. It keeps the new
  inserts that wait for a position on a stack, in ascending op ID order. At each
  insert of the document, it first places every waiting insert with a greater op
  ID. Thus a new insert skips the siblings with a greater op ID, and their
  descendants, which also have greater op IDs.
- `OpId` is `(counter, actor index)` and compares counter first (`src/types.rs`,
  lines 430-444). The actor index is an index into the actor table of the
  document. The table is a `Vec<ActorId>` that is kept sorted
  (`Automerge::put_actor_ref`, `src/automerge.rs` line 1309). When a new actor goes
  into the middle of the table, `OpSet::insert_actor` changes the index of each op
  (`src/op_set2/op_set.rs` line 1385). `ActorId` derives `Ord` on its bytes. So the
  index order is the byte order, and the order in which a document first sees the
  actors does not matter. The observer rows of the probe check this.

Not checked: inserts that make a subtree (a sibling with its own descendants),
siblings that are deleted, and a loaded document with an actor table that is not
sorted. The first two follow from the code above, but no probe runs them.

## Findings with no probe yet, seen in the grid

- **Yrs: repetition 1 of one cell is about 2.5 times slower.** `random_position-1e5`
  took about 2,200 ms in repetition 1, and about 870 ms in repetitions 2 and 3, in two
  runs. Repetition 1 has other ids, other positions, and the baseline author effect,
  so the ids are one candidate of three. A probe needs the cell's 10⁵ seeded positions
  and the two Yrs client ids, and must vary one of the three at a time.
- **Automerge and Loro: an enabled `tracing` span formats its arguments.**
  Automerge's `load_changes` records the whole change graph with `Debug`. With a log
  subscriber at INFO, one received change on the paper took about 125 ms instead of
  about 21 ms. Replicant now keeps these crates at WARN (`replica::logging`). A probe
  is the `automerge-apply-cost` probe with a subscriber installed.

## Findings with a test in Replicant

These are checked by `just test`, not by `just findings`:

| Finding | Test |
|---|---|
| Converged Loro replicas can give snapshots of different sizes | `loro_snapshot_sizes_of_converged_replicas_differ_by_under_one_percent` (replica) |
| Converged Yrs replicas with different histories have the same state vector and delete set | `yrs_fingerprint_ignores_history`, `yrs_fingerprint_ignores_history_on_random_edits` (replica) |
| gRPC's default limit of 4 MiB stopped large sync messages | `a_sync_message_above_4_mib_arrives` (orchestrator) |
| The log filter keeps the CRDT libraries at WARN | `libraries_are_at_warn_by_default` and two more (replica, `logging`) |

## Findings with no probe yet

- **Automerge JS 3.x applies updates one at a time slowly.** From 3.0.0, one
  `loadIncremental` costs more as the document grows. One batch is fast on all
  versions. On B1.1, the apply phase took 75 ms on 2.1.10 and 5,165 ms on 3.0.0.
  `tools/crdt-benchmarks/` runs the harness, but no probe separates the per-update
  cost. See `docs/crdt-benchmarks-guide.md`.
- **Automerge merge time depends on the sort position of new actors.** See "Automerge
  actor order" in `docs/replay.md`. The measurement used a change that was not merged,
  so it cannot be run again from a tracked commit.
