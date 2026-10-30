# Raft Consensus in Go

An educational implementation of **leader election and in-memory log replication**. I implemented the protocol state machine in `raft/raft.go`, using the supplied RPC simulation and reference tests to exercise failures, partitions, and unreliable delivery.

## Architecture overview

```text
Start(command) -> leader log -> AppendEntries -> follower logs
                       |
                       v  majority replication + current-term check
                  commitIndex -> applier -> ApplyMsg on applyCh
```

Each peer maintains its role, term, one vote per term, log, commit index, and apply index. Leaders track per-follower progress through `nextIdx` and `matchIdx`. Randomized deadlines drive elections; heartbeats share the AppendEntries path with replication.

## Implemented features and design choices

| Implementation | Reason | Trade-off |
|---|---|---|
| Follower/candidate/leader state machine and log freshness checks | Reject stale leaders and candidates | RPC replies must be rechecked after acquiring the mutex |
| ConflictTerm / ConflictIndex backup | Skip conflicting log ranges instead of decrementing one entry per rejected RPC | More protocol bookkeeping |
| Majority commit with a current-term restriction | Preserve Raft's commitment rule after leadership changes | Older entries become committed indirectly |
| Copy apply work under lock, then send after unlocking | A blocked application consumer must not hold the protocol mutex | Caller must continuously drain `applyCh` |
| Simulated network and reference test harness | Exercise loss, reordering, and partitions reproducibly | Does not measure real-network throughput |

**Scope:** election, replication, log repair, commitment, and ordered application. Persistence, crash recovery, snapshots, and membership changes are not implemented; this is not a production database.

## Reproduce verification

Requires Go 1.22+ and a toolchain supporting the race detector. From the repository root:

```sh
go test -race -run '3[AB]$' -count=1 -timeout=180s ./raft
```

The selected suite contains **12 tests** for election, re-election, agreement, quorum loss, concurrent proposals, rejoin, conflict backup, RPC usage, and unreliable delivery. It passed during portfolio verification on 2026-10-29. This is a correctness check on the supplied simulated network, not a QPS or latency benchmark. The first run may download declared Go modules.

## API and code map

```go
rf := raft.Make(peers, myPeerIndex, applyCh)
term, isLeader := rf.GetState()
index, proposalTerm, accepted := rf.Start(command)
rf.Kill()
```

- `raft/raft.go`: protocol logic and concurrent loops implemented for this project.
- `raft/test_test.go`, `raft/config.go`: supplied tests and cluster harness.
- `labrpc/`, `labgob/`: supporting simulated transport and serialization.
- `raft/persister.go`: scaffolding; persistence is outside this implementation's scope.
- [Design notes](docs/design.md), [development history](docs/devlog.md), and [interview walkthrough](docs/portfolio-walkthrough.md).

Generated caches and executables are excluded by `.gitignore`. Historical test transcripts remain development records rather than fresh performance evidence.
