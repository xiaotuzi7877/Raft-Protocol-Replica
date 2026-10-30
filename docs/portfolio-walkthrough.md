# Raft interview walkthrough

## 60-second explanation

I implemented Raft's election and log-replication mechanics in Go. The challenging cases were late RPC replies, divergent follower logs, and an application consumer blocking the apply channel. I addressed these through term/state rechecks, conflict hints, and an applier that releases the mutex before sending. The implementation is in-memory; I do not claim durability or production throughput.

## Deep-dive questions

1. Trace a command from `Start` through AppendEntries, majority commit, and ApplyMsg.
2. Why compare last-log term before last-log index when voting?
3. What happens if a higher-term reply arrives after the peer changes role?
4. Why is majority replication alone insufficient to commit an older-term entry?
5. How do conflict-term/index hints reduce rejected replication rounds?
6. Why release the mutex before sending on applyCh? Describe the blocked-consumer case.
7. What would persistence require? Stable term/vote/log state, restore logic, and crash-recovery tests are future work.

## Evidence

The 12 supplied 3A/3B tests passed with the race detector during this verification. This was one selected suite run, not a repeated stress benchmark. Educational transport and test infrastructure are distinct from the personal protocol implementation.
