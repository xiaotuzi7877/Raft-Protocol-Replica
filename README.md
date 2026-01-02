# Raft Consensus (Go) — Leader Election & Log Replication

A from-scratch Go implementation of the **Raft consensus protocol** (leader election + log replication) built as an independent re-implementation project for distributed systems practice. The scope matches the classic educational Raft labs (e.g., MIT 6.824/6.5840 Lab 3A/3B–style): correctness under failures, partitions, and RPC reordering—without persistence/snapshots.

**What this is:** a clean, test-driven re-implementation of Raft’s core mechanics.  
**What this is not (by design):** persistence, snapshots, dynamic membership changes.

---

## Project Goals

- Reproduce Raft’s core safety and liveness behavior:
  - Leader election with randomized timeouts
  - Log replication via AppendEntries
  - Majority-based commitment + state-machine apply pipeline
- Make concurrency decisions explicit and robust:
  - Avoid deadlocks by never sending on channels while holding Raft’s mutex
  - Discard stale RPC replies using term/state re-checks under lock
- Keep the code navigable and well-documented:
  - `docs/design.md` for architecture notes
  - `docs/devlog.md` for the full development story (bugs, fixes, optimizations)

---

## Highlights (What I implemented)

### Leader Election
- Follower / Candidate / Leader state machine
- Randomized election timeouts (reduce split votes)
- Term-based step-down:
  - Any RPC with a higher `term` immediately demotes a node to follower
- Voting rules:
  - One vote per term
  - Candidate’s log must be “at least as up-to-date” as the voter’s log

### Log Replication (AppendEntries)
- Heartbeats and replication share the same AppendEntries RPC path
- Follower-side strict validation of `PrevLogIndex` / `PrevLogTerm`
- Divergent suffix repair:
  - Truncate conflicting entries
  - Append leader’s entries
- Fast rollback (performance):
  - Follower returns `ConflictTerm` / `ConflictIndex`
  - Leader uses hints to jump `nextIndex` backward instead of linear `--`

### Commit & Apply
- Commit rule:
  - Leader advances `commitIndex` only when an index `N` is replicated on a majority **and** `log[N].Term == currentTerm`
- Apply pipeline:
  - Background goroutine batches `[lastApplied+1, commitIndex]`
  - Copies entries under lock, then unlocks before sending to `applyCh`

### Concurrency & Safety
- All long-running loops check `killed()`
- `Kill()` sets a flag (does not forcibly stop goroutines)
- No channel send while holding `rf.mu`
- RPC replies are re-validated under lock to ignore stale responses

---

## Architecture Overview

Each server maintains:

- **State:** `Follower | Candidate | Leader`
- **Term & vote:** `currentTerm`, `votedFor`
- **Log:** `[]LogEntry` (1-based indexing; `log[0]` is a dummy entry)
- **Commit/apply:** `commitIndex`, `lastApplied`, `applyCh`
- **Leader-only replication state:** `nextIndex[]`, `matchIndex[]`
- **Timing:** election deadline + periodic heartbeat interval

Locks:
- `rf.mu` protects all Raft fields
- A global `randLock` guards `math/rand` usage

---

## Core API

### Create a node
```go
rf := raft.Make(peers []*labrpc.ClientEnd, me int, applyCh chan raft.ApplyMsg)
```

### Check leadership
```go
term, isLeader := rf.GetState()
```

### Propose a command (leader only)
```go
index, term, ok := rf.Start(cmd)
// if not leader: ok=false, index=-1 (or ok=false with sentinel index)
```

### Consume committed entries
Your service/test harness should continuously read from `applyCh`:

```go
for msg := range applyCh {
    if msg.CommandValid {
        // Apply msg.Command at msg.CommandIndex
    }
}
```

---

## Example Integration Flow (Minimal)

1. Build a simulated network using `labrpc`
2. Create `applyCh` per node and spawn an applier goroutine per node
3. Call `raft.Make(...)` for each node with its peer endpoints
4. To replicate commands:
   - Find a leader via `GetState()`
   - Submit `Start(cmd)` to the leader
5. Apply committed commands from `applyCh`

---

## Repository Layout

- `raft/raft.go` — Raft core implementation
- `raft/util.go` — debug toggles (`DPrintf`) + logging helpers
- `raft/config.go` — test harness utilities
- `raft/test_test.go` — reference tests
- `raft/persister.go` — persistence stub (not implemented)
- `labrpc/` — simulated RPC network
- `labgob/` — encoding/decoding for RPC payloads
- `docs/design.md` — 3A design notes (state machine + invariants)
- `docs/devlog.md` — development log (issues → fixes → optimizations → test outcomes)
- `raft/test*.txt` — historical test outputs (optional baseline)
- `go.mod` — module `cs351`, Go 1.22 (includes `zerolog`, currently unused)

---

## How It Works (Implementation Notes)

### 1) Election Loop
- A `ticker()` runs periodically (polling interval ~25ms) and checks whether the election deadline has passed.
- If timed out and not a leader:
  - Become candidate
  - Increment term
  - Vote for self
  - Send `RequestVote` RPCs
- On majority votes:
  - Become leader
  - Immediately broadcast one round of heartbeats
  - Start periodic heartbeat broadcasts

### 2) AppendEntries as “the unified engine”
- Heartbeats are AppendEntries with empty `Entries`.
- Leader sends per follower:
  - `PrevLogIndex = nextIndex[follower] - 1`
  - `PrevLogTerm  = log[PrevLogIndex].Term`
  - `Entries      = log[nextIndex[follower]:]` (may be empty)
  - `LeaderCommit = commitIndex`

Follower behavior:
- If `PrevLogIndex` beyond follower log length → reject with conflict hint
- If term mismatch at `PrevLogIndex` → reject with conflict hint
- Else:
  - Truncate follower log suffix if needed
  - Append new entries
  - Update `commitIndex` using `LeaderCommit`

### 3) Fast Backup (performance optimization)
When AppendEntries fails, follower returns:
- `ConflictTerm` and `ConflictIndex`

Leader uses these hints to move `nextIndex` backward in jumps, avoiding slow linear rollback.

### 4) Commit & Apply
- Leader computes commit advancement by scanning for an index `N` such that:
  - replicated on a majority, and
  - `log[N].Term == currentTerm`
- Applier goroutine:
  - Copies entries to apply under lock
  - Unlocks
  - Sends `ApplyMsg` to `applyCh` (deadlock-safe)

---

## Build & Test

From repo root:

```bash
cd raft
go test -race
```

Run parts separately:

```bash
go test -race -run 3A
go test -race -run 3B
```

Stability stress:

```bash
for i in {1..5}; do go test -race; done
```

No external network dependencies required.

---

## Debugging

- Toggle debug output in `raft/util.go` (e.g., `Debug`, `DPrintf`)
- `raft/raft.go` contains categorized debug flags (election/log/commit, etc.)
- If tests are too noisy, disable debug flags for quiet runs.

---

## Constraints / Known Limitations

- ❌ No persistence (no crash recovery)
- ❌ No snapshotting / log compaction
- ❌ No dynamic membership changes / joint consensus
- `applyCh` backpressure is not handled internally (caller must drain it)
- `math/rand` seeding strategy can be improved (future work: per-node RNG)
- `zerolog` is currently unused (reserved for future structured logging)

---

## Future Work

- Implement persistence via `Persister`:
  - Store `currentTerm`, `votedFor`, and the log
  - Restore state on restart
- Add snapshotting + `InstallSnapshot` RPC
- Add membership changes (joint consensus)
- Replace ad-hoc debug prints with structured logs (`zerolog`)

---

## Documentation

- `docs/design.md` — design overview and invariants
- `docs/devlog.md` — full dev log (issues → fixes → optimizations → test outcomes)

---

## Notes & Credits

This repository focuses on the Raft state machine and correctness logic in `raft/raft.go`.  
The RPC simulation (`labrpc`) and encoding helpers (`labgob`) provide the controlled environment needed to test distributed behavior.

