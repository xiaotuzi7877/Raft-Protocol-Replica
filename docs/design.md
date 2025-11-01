# Raft 3A Design Sketch
Outlines the high-level design for the Raft leader election (Part 3A).

## 1. Core Components
My implementation is built around three main concepts:

* **`Raft` Struct:** A Go object (`struct`) that holds all state for a single Raft peer (its term, its state, who it voted for, etc.).
* **RPC Handlers:** Methods on the `Raft` struct that respond to requests from other peers (e.g., `RequestVote`, `AppendEntries`).
* **Goroutines:** Long-running loops that drive the logic, primarily the `ticker()` goroutine for elections.

## 2. State Machine
The core logic is a state machine with three states: **Follower**, **Candidate**, and **Leader**.

### Key State Fields
* `state (State)`: The current role of the peer (Follower, Candidate, or Leader).
* `currentTerm (int)`: The latest term this peer has seen.
* `voteTo (int)`: Who this peer voted for in the `currentTerm` (-1 means nobody).
* `electionDeadline (time.Time)`: The time when this peer will time out and start an election.
* `log (LogEntry[])`: The peer's log (for 3A, used only for the up-to-date check).

## 3. Logic Flow

### Follower (Default State)
* **Job:** To listen to Leaders and Candidates and reset its timer.
* **`ticker()`:** The `ticker` goroutine does nothing as long as `time.Now()` is *before* `electionDeadline`.
* **On `AppendEntries` (Heartbeat) Received:**
    1.  If the heartbeat's `Term >= currentTerm`, I accept it as valid.
    2.  call `rf.becomeFollowerLocked(args.Term)` if the term is new.
    3.  call `rf.resetElectionDeadline()` to reset my timer. This prevents me from starting an election.
* **On `RequestVote` Received:**
    1.  check if `args.Term >= currentTerm`.
    2.  check if my `voteTo` is -1 (or I already voted for this candidate).
    3.  check if the candidate's log is at-least-as-up-to-date as mine (`cUpToDate` logic).
    4.  If all checks pass, I grant the vote (`reply.GrantVote = true`) and call `rf.resetElectionDeadline()`.
* **On Timeout:**
    1.  The `ticker()` goroutine sees `time.Now().After(rf.electionDeadline)`.
    2.  It calls `rf.startElectionLocked()`.
    3.  transition to **Candidate**.

### Candidate
* **Job:** To win an election.
* **On Entry (in `startElectionLocked`):**
    1.  Increment `currentTerm`.
    2.  Set `state = Candidate`.
    3.  Vote for myself (`voteTo = rf.me`).
    4.  Reset my own `electionDeadline`.
    5.  Start a new goroutine for *each* peer to send a `RequestVote` RPC.
* **Counting Votes:**
    1.  track the number of votes received in the `startElectionLocked` goroutine.
    2.  If `votes >= (numPeers / 2) + 1` (a majority): I win.
    3.  transition to **Leader**.
* **Losing the Election:**
    1.  If I receive an `AppendEntries` (heartbeat) from a *new* Leader (with `Term >= currentTerm`):
    2.  call `rf.becomeFollowerLocked(args.Term)`.
    3.  transition back to **Follower**.
* **On Timeout (Split Vote):**
    1.  If my `electionDeadline` expires *again* and I'm still a Candidate, my `ticker` simply calls `startElectionLocked` again, starting a new election for `currentTerm + 1`.

### Leader
* **Job:** To assert authority and prevent new elections.
* **On Entry (Winning Election):**
    1.  Immediately call `rf.sendHeartbeatsOnceLocked()` to broadcast an empty `AppendEntries` RPC to all peers. This establishes authority and stops other Candidates.
    2.  Start the `leaderHeartbeats()` goroutine.
* **`leaderHeartbeats()` Loop:**
    1.  This is a `for` loop that runs as long as I am Leader.
    2.  It `time.Sleep()` for the `HBinterval`.
    3.  It broadcasts `AppendEntries` (heartbeats) to all peers.
* **Losing Leadership:**
    1.  If I receive *any* RPC (or RPC reply) with a `Term > currentTerm`:
    2.  call `rf.becomeFollowerLocked(newTerm)`.
    3.  transition back to **Follower**. My `leaderHeartbeats` loop will see `rf.state != Leader` and exit.

## 4. Concurrency
two main locks:

1.  **`rf.mu (sync.Mutex)`:** A single, "big" mutex that protects all fields inside the `Raft` struct (e.g., `currentTerm`, `state`, `voteTo`).
    * All RPC Handlers (`RequestVote`, `AppendEntries`) lock this mutex at the very beginning and `defer` its unlock.
    * The `ticker()` goroutine locks it to check the state and deadline.
    * All helper functions (`startElectionLocked`, `becomeFollowerLocked`) assume the lock is already held.

2.  **`randLock (sync.Mutex)`:** A separate, *global* mutex.
    * **Purpose:** To fix a data race on the global `rand` package.
    * The `randomizedElectionTimeout()` function (which is global) locks `randLock` before calling `rand.Seed()` and `rand.Intn()`, and unlocks it after. finally prevents two nodes from seeding and getting the exact same "random" timeout value at the same time, which was causing election storms (split votes).