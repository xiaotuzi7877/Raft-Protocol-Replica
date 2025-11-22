1.1 Role: State = follower/candidate/leader
plan: 
* Define State enum with iota: 0 Follower, 1 Candidate, 2 Leader
* Add state State to Raft
* In Make(), rely on zero value → Follower (temporary)
* GetState(): lock → read state → isLeader := (state == Leader) → return (term, isLeader)
* Add helper stateIsLeaderNoLock() (only under lock; optional)

Touched: State (new), Raft.state (new), Make, GetState, helper

behavior
* Builds; tests can read correct isLeader

1. 2 Add term info (currentTerm / voteTo) and make GetState() return real term
goal
* Add core term fields in Raft:
* currentTerm int — current term (increments when starting a new election)
* voteTo int — candidate id we voted for in currentTerm (or -1 if none)
* Update GetState() to return the real currentTerm (not a placeholder)

currentTerm drives role changes (seeing a higher term → step down to Follower) and “who is newer”.
voteTo enforces “at most one vote per term”, preventing double-vote.
Matches Raft Figure 2 design (persistent in full system; here we keep in memory but same semantics).

add:
* Struct: add currentTerm, voteTo to Raft
* Init: in Make(), set currentTerm = 0, voteTo = -1
* Method: GetState() (under lock) → return currentTerm, (state == Leader)

GetState() now reports true term.

Keep fields guarded by mu.

Names must be lower-case in Raft (internal); only RPC arg/reply fields need to be exported later.

This step prepares for RequestVote logic (term compare + one-vote-per-term rule).


1.3 Define RequestVote RPC struct with return
goal:
* Make term/vote state correct and consistent.
* Implement a minimal RequestVote RPC that can reply with a vote (no log up-to-dateness yet, no election loop).

changed:
1. Raft struct: ensure voteTo int exists.
2. Make(...): set voteTo = -1 explicitly.
3. In RequestVote(...): when args.Term > currentTerm, set currentTerm = args.Term, voteTo = -1 (intentionally not forcing state = Follower yet — will fix next step).

* node can respond to vote requests and grant at most one vote per term.
* GetState() now returns real term from Step 2.
* No election loop / no log checks yet (intentional).

Notes
* Add log up-to-date rule using LastLogTerm/LastLogIndex.
* Keep all shared state under mu; RPC arg/reply fields must be exported (capitalized).


1.4 Step down on higher term + ticker() with randomized election + minimal heartbeats

goal
1. On seeing a higher term: immediately step down to Follower and update currentTerm.
2. Add a background ticker() that uses randomized election timeouts to self-campaign.
3. For stability, add minimal heartbeats (empty AppendEntries) at ≤10/s.

* Raft treats higher term as authority → prevents stale Candidate/Leader from misbehaving.
* Random timeouts avoid lock-step elections and split votes.
* Heartbeats keep Followers from timing out while a healthy Leader exists.

changes
1. Struct:
* electionDeadline time.Time — when to time out and start an election
* heartbeatInterval time.Duration — set to ~120ms (≈8.3/s, under tester’s 10/s cap)

2. Helpers:
randomizedElectionTimeout() -> 750–1050ms (≫ 120ms)
resetElectionDeadline() — set electionDeadline = now + randomizedElectionTimeout() (caller holds mu)

3. New goroutines:
* ticker() — runs forever; if state != Leader and now > electionDeadline → start election
* leaderHeartbeats(term int) — while state==Leader && currentTerm==term, send empty AppendEntries every heartbeatInterval
  
4. election path (startElectionLocked, caller holds mu)
* currentTerm++
* votedFor = me
* state = Candidate
* resetElectionDeadline()
* Unlock → send RequestVote to all peers concurrently; count VoteGranted
* If majority and currentTerm unchanged → become Leader, start leaderHeartbeats(termAtWin)

5. demotion rule (applies in RPC handlers)
If any RPC arrives with args.Term > currentTerm:
* currentTerm = args.Term
* votedFor = -1
* state = Follower
* resetElectionDeadline()


1.5 — Add up-to-date rule to RequestVote (Raft §5.4.1 / Fig.2)
Goal：Before granting a vote, check the candidate’s log is at least as up-to-date as mine using (LastLogTerm, LastLogIndex).

* Prevent an “old log” candidate from winning and rolling the cluster back.
* 3A may pass without it, but adding now avoids 3B surprises.

changes
1.Types
* type LogEntry struct { Term int; Command interface{} }
* rf.log []LogEntry (can stay empty in 3A)

2. Helper： func (rf *Raft) lastLogIndexTerm() (int, int) 
* RPC args (candidate fills): LastLogIndex int, LastLogTerm int
* RPC reply: GrantVote bool (capitalized for RPC)

3. handler logic (minimal, beginner style)
* Keep the term rules first (reject lower term; on higher term: currentTerm=args.Term, votedFor=-1, step to Follower & reset deadline).
* Then up-to-date check before granting:
* Keep your naming style: voteTo, HBinterval, GrantVote


1.6 — unify follower downgrade logic + send immediate heartbeat after election
Goal:Centralize the “step down to Follower on higher term” behavior into one helper (becomeFollowerLocked) instead of rewriting the same four lines everywhere.
* When a node wins an election, send an instant heartbeat to all peers so the cluster stabilizes faster.

* Previously, RequestVote, AppendEntries, and several reply handlers each had duplicated code:
rf.currentTerm = newTerm
rf.state = Follower
rf.voteTo = -1
rf.resetElectionDeadline()

-->  one call to becomeFollowerLocked(term) handles all cases.
* Sending a heartbeat right after winning election ensures all other nodes quickly reset their election timers and recognize the new leader, avoiding split elections.

changes
1. New helper
func (rf *Raft) becomeFollowerLocked(term int) 
* Called whenever a node detects a higher term in any RPC or reply.

2. Immediate heartbeat
* After winning the election in startElectionLocked():
    rf.state = Leader
    rf.sendHeartbeatsOnceLocked()
→ broadcast one round of AppendEntries (empty heartbeat).
* sendHeartbeatsOnceLocked() now reused consistently as the one-shot “announce leadership” function.


# Debug

# test1.txt
1. TestInitialElection3A (initial election)
Logs are clean:
* S0 & S1 receive heartbeat — accepted HB from S2 — and reset election deadline.
* Then S2 keeps broadcasting heartbeat, cluster stays stable.
Conclusion: initial election + heartbeat logic are correct.

2. TestReElection3A (re-election)
Logs are very messy.
* S1 times out, wins T1, becomes Leader.
* Tester partitions S1 → S1 starts printing HB timeout/no-reply
* 22:07:28.28…: S0, missing S1’s heartbeat, times out → starts T2 and wins.
* Tester partitions S0 → S0 also prints HB timeout/no-reply.
* Problem point: 22:07:29.781…, S1 and S2 time out in the same millisecond:
    [TIMR] S1 election timeout at T2…
    [TIMR] S2 election timeout at T2…

Result: both start T3, both self-vote, neither gets 2 votes (majority) → split vote.

* Around 22:07:30.6… they time out together again, start T4, fail again.
* Too many repeated failures ⇒ there’s a logic issue.

3. TestManyElections3A (many elections)
Logs show an “election storm”: T1, T2, T3, T4, T5, T6… nodes keep starting elections at the same time.

My analysis (root cause):

（1）S1 and S2 always time out together ⇒ their electionDeadline values are identical.
（2）The only explanation: my randomizedElectionTimeout() is wrong.

func (rf *Raft) randomizedElectionTimeout() time.Duration { ... }
func (rf *Raft) resetElectionDeadline() { ... }

* Found it! When I implemented Devlog 1.6 (fix rand race), I missed the key step.
* I thought I fixed rand, but I still call rand.Seed(time.Now().UnixNano()) inside randomizedElectionTimeout.
* When S1 and S2 receive the same heartbeat from the Leader, they both call resetElectionDeadline() in the same nanosecond.
* That gives them the same seed → the same “random” → the same timeout.

## Conclusion: my “random” timeout is not random at all. It causes frequent split votes. Any earlier pass was pure luck.

Alternation：
* Per-node RNG: add r *rand.Rand to Raft.
* Init in Make() (once per node): create a unique seed per peer using me as an offset/xor so seeds are guaranteed different.
* Update randomizedElectionTimeout(): use the per-node rf.rnd, not the global RNG.
* Remove all rand.Seed() calls: never reseed inside helpers.


1.8 BUG fixed:  Fix rand + tighten RequestVote
* My thought: the race means multiple goroutines are fighting the same rand.
* So I add a global lock. Only one goroutine can seed/draw at a time → no race; minimal code change.

changes
* Global lock: at top of raft.go (after imports):
* randomizedElectionTimeout(): wrap the whole body with randLock.Lock() / Unlock(). (No other changes in Make or Raft struct.)

RequestVote logic:
* Vote rule: (I haven’t voted || I voted for you) && (your log is up-to-date).
* Move resetElectionDeadline() into the branch where I actually grant the vote.
* Remove the previous resetElectionDeadline() from the “log compare” path (no reset on mere comparison).
* Add a print line to confirm the new branch runs (*** GRANTED VOTE ***).

* The global lock serializes access to the global RNG → removes race.
* Only resetting election deadline when I really grant the vote matches intent and avoids accidental timer pushes.

tests

Ran go test -run 3A -race -v > test1.txt → bottom shows PASS and ok.

go test -race also clean (no race). The randLock patch works.

In TestReElection3A, found the storm point:
* Now S0 and S2 time out ~100ms apart (no longer simultaneous) → split-vote storm gone.
* Saw my new *** GRANTED VOTE *** prints → RequestVote fix active.

* PART B

Vatile and Leader State Initialization + 1-Based Log Indexing
Implementation Details

1. Added new state variables
* applyCh chan ApplyMsg: channel for delivering committed entries to the service/tester.
* commitIndex int, lastApplied int: standard Raft volatile state on all servers.
* nextIndex []int, matchIndex []int: leader-only state tracking replication progress.

2. Log initialization
* Created a dummy log entry in Make(): rf.log = []LogEntry{{Term: 0}}
  * This reserves log[0] as an unused placeholder, so all valid entries start at index 1.

* Updated lastLogIndexTerm():
* Initialization in Make()
  * Store applyCh in the Raft instance.
  * Initialize commitIndex = 0, lastApplied = 0.
* Follower and Leader behavior changes
  * Follower downgrade (becomeFollowerLocked):Clears nextIndex and matchIndex (since followers do not need them), but leaves commitIndex and lastApplied untouched.
  * Leader promotion (initLeaderVolatileLocked): Called right after achieving majority in startElectionLocked().

This prepares the leader to replicate new entries starting from its current log end.


* The Raft instance now maintains per-role volatile states consistent with Figure 2 in the Raft paper.
* Log indices are unified and future (PrevLogIndex, PrevLogTerm) checks will align cleanly with slice access.
* This step does not yet implement Start(), replication, or commit advancement, but those will build directly on these structures.

2.2 Generalized AppendEntries + Leader Start() path
Enable real log replication in Part 3B by implementing full AppendEntries semantics and a unified send path that also covers heartbeats (empty Entries). Start(command) appends locally on the leader and triggers replication. We keep the 1-based log convention (dummy log[0]).

Implementation Details
1. RPC types add new arguments
2. Heartbeat = AE with Entries == nil or len(Entries) == 0, but we still send PrevLog* and LeaderCommit.

* Unified send path (leader)
  * Replace any ad-hoc “heartbeat” calls with a single sendAppendEntries(peer, args, reply) flow.
  * For each peer, compute:
    * prev := rf.nextIndex[peer] - 1 (may be 0)
    * PrevLogIndex = prev
    * PrevLogTerm = rf.log[prev].Term (safe because of dummy at index 0)
    * Entries = rf.log[rf.nextIndex[peer]:] (can be empty → heartbeat)
    * LeaderCommit = rf.commitIndex
  * The call may be issued by:
    * immediate broadcast after Start(command),
    * periodic leader loop (what used to be “heartbeats”).

* Start(command) (leader only)
Under lock: if not leader → return (-1, term, false).
  * Return (index, term, true) immediately (non-blocking).
  * After unlock, asynchronously trigger a replication round to all peers via the unified send path.

* Follower: AppendEntries handler
  * Term rules first: args.Term > rf.currentTerm → becomeFollowerLocked(args.Term)
  * PrevLog check* (1-based with dummy):
    * If  > lastIndex (follower log too short):
      * reply.Success = false
      * basic conflict hint (placeholder):
    * Else if rf.log[].Term != args.PrevLogTerm:
      * reply.Success = false
      * basic conflict hint (placeholder):

  * Match case: Compute the first new index: start :=  + 1
    * If follower has entries beyond start-1, and they conflict with args.Entries, truncate:


  * Commit advancement (follower): Application to applyCh is deferred to US3/US4; for now we only update commitIndex.

* Heartbeat as AE
Periodic leader loop now sends the same AE structure with Entries possibly empty.
Always include LeaderCommit so followers can advance their commitIndex promptly.

Touched Components
* AppendEntriesArgs/Reply definitions
* Leader send logic (unified sendAppendEntries(...) based on nextIndex
* Start(command) implementation (append locally + async replicate
* AppendEntries handler on follower (PrevLog* check, truncate/append, commit advance)
* Leader’s periodic broadcaster (now uses the same AE path)

2.3 Follower AE path — strict check, overwrite/append, commit advance
Make follower AE fully spec-compliant: verify PrevLog*, fix divergent suffix, append new entries, then advance commit.

Changes (concise)
* Strict match:
	* If  > lastIdx: Success=false, ConflictTerm=-1, ConflictIndex=lastIdx+1.
	* Else if log[].Term != args.PrevLogTerm: Success=false, ConflictTerm=myPrevTerm, ConflictIndex=.
* On match:
	* Find first divergence from start := +1; truncate log at first mismatch.
	* Append remaining args.Entries.
	* lastNewIndex :=  + len(args.Entries).
	* commitIndex = min(args.LeaderCommit, lastNewIndex).
	* Success=true.
	* Heartbeats: Entries empty ⇒ lastNewIndex == PrevLogIndex; still advance commitIndex with LeaderCommit.

 
2.4 Start(cmd) and log replication

Goal 
*   Goal is to implement Start(), letting the leader accept commands and immediately try replicating them.
*   The process seems to be two steps: store the command locally, then send it out.
*   For sending, considered a new `doReplication` function. But the existing `sendHeartbeatsOnceLocked` is very similar. It already iterates peers to send messages.
*   Avoid copy-paste code. Better to just upgrade the existing function.
    *   Old logic: only sends empty heartbeats (Entries: nil).
    *   New logic: check nextIndex for each peer. If there are new logs, pack them. Otherwise, send an empty heartbeat.
*   The plan: Start() will just call this upgraded `sendHeartbeatsOnceLocked`.

changes
1. Start() function
*   The entry point. Logic is straightforward.
*   Lock -> append command to rf.log -> update leader's own matchIdx and nextIdx.
*   Crucial step: call sendHeartbeatsOnceLocked() to trigger replication. This is done while holding the lock.

1. Refactoring sendHeartbeatsOnceLocked
*   This function becomes the main engine for replication.
*   Deadlock fix: Start() already holds the lock. If this function also locks at the top, it's a deadlock.
    *   Solution: remove the lock from the function's start. Re-acquire it inside the go func that handles the reply.
*   Dynamic Entries: no more hardcoded Entries: nil.
    *   Entries are now calculated per-peer: `entries = rf.log[rf.nextIdx[peer]:]`.
    *   PrevLogIndex and PrevLogTerm also calculated per-peer, based on nextIdx - 1. Not a single lastIdx anymore.
*   Reply Handling (simple version for now):
    *   On Success: advance nextIdx and matchIdx.
    *   On Failure: just decrement nextIdx. It's slow, but simple and less error-prone.

Notes
*   Variable name confusion. Mixed up PrevLogIdx and PrevLogIndex. Compiler errors helped fix it by aligning with struct definitions.
*   Closure variable trap in the for loop. Almost used the loop's `args` variable directly in the go func.
    *   Fixed by passing args and reply as parameters to the goroutine, ensuring each gets its own copy.

2.5 Leader's Commit Logic & Apply Channel

Goal / Thinking
*   Raft can elect and append entries, but doesn't know when an entry is "committed". Also needs to send committed commands to the upper layer.
*   Two main problems to solve based on Figure 2.
*   First, how does the leader update its commitIndex?
    *   Have the matchIdx array, which tracks follower progress.
    *   Logic should be: find an index N that is replicated on a majority of nodes. And log[N] must be from the current term. Then, commitIndex can be advanced to N.
    *   How to find the majority index? Sorting matchIdx to find the median seems elegant, but maybe too complex for now.
    *   A simpler, brute-force way: iterate backwards from the end of the log. For each index N, check if it meets the majority condition.
*   Second, how to send committed logs to applyCh?
    *   Cannot send to the channel while holding the main lock (rf.mu). The send could block, causing a deadlock for the whole Raft node.
    *   Solution: a dedicated background goroutine.
    *   How does this goroutine know when to wake up? `sync.Cond` is the standard, but looks complicated.
    *   Compromise: use polling. An infinite loop that checks for work and then sleeps for ~10ms. Less efficient, but much simpler and safer to implement correctly.

changes
1. Leader commit logic (in sendHeartbeatsOnceLocked)
*   In the RPC reply handler, after a successful AppendEntries reply.
*   After updating the follower's matchIdx, add a new block to try advancing the leader's commitIndex.
*   The logic: loop backwards from the last log index down to the current commitIndex.
*   For each index N, count how many peers have matchIdx[i] >= N.
*   If a majority is found AND log[N].Term == currentTerm, update commitIndex = N and break the loop.

2. Applier goroutine
*   New helper function: `checkIfStale()` (or `applier()`).
*   An infinite loop that runs in the background.
*   Inside the loop: lock, check if lastApplied < commitIndex.
*   If not behind, unlock and sleep for a short duration (e.g., 10ms).
*   If behind: increment lastApplied, get the log entry, then critically, **unlock** before sending the ApplyMsg to applyCh.

3. Initialization in Make()
*   Start the applier goroutine: `go rf.checkIfStale()`.

Notes
*   The term check is critical. Initially forgot the `log[N].Term == rf.currentTerm` condition. Without it, a leader could wrongly commit an entry from a previous term. This would violate safety rules.
*   Deadlock fear is real. In the applier, unlocking *before* the channel send is non-negotiable. If the channel blocks while the lock is held, the entire Raft node freezes. Took a bit to debug this thought process.

Debug: applyCh deadlock risk & efficiency optimization

*   Problem found: sending ApplyMsg directly can block the main logic.
*   Initial idea of a background goroutine had a major flaw. If it holds the lock (rf.mu) while writing to applyCh, and the channel is full (tester is slow), the whole system deadlocks. The tester might try to call GetState(), which also needs the lock.
*   The operations must be decoupled. Reading the log needs a lock, sending to the channel must not.
*   Also, if lastApplied is 100 entries behind commitIndex, locking and unlocking 100 times is very inefficient. Should be done in a batch.

changes
1. New `checkIfStale` goroutine
*   This is a standalone, polling-based applier.
*   Batch copy: Inside a lock, if lastApplied < commitIndex, copy all log entries in the range [lastApplied+1, commitIndex] to a temporary local slice (`msgs`).
*   Immediate update: Still inside the lock, update lastApplied to the new commitIndex value.
*   Unlock and send: After unlocking, iterate through the local `msgs` slice and send each message to applyCh. This prevents blocking the main Raft state machine.

1. Initialization in `Make()`
*   Start the new goroutine: `go rf.checkIfStale()`.

Notes
*   This pattern (lock, copy data, unlock, process data) is key to avoiding deadlocks with channels while maintaining data consistency.
*   The batching approach significantly improves efficiency when a follower is catching up or after a new leader commits many logs at once.

Debug: FailAgree3B failure and slow log catch-up

Goal / Thinking
*   Test results:
    *   TestBasicAgree3B: PASS ✅
    *   TestRPCBytes3B: PASS ✅
    *   TestFailAgree3B: FAIL ❌ (took 16.99s)
*   The failure in `TestFailAgree3B` isn't a deadlock, because the test ran for a long time before failing. The error `one(106) failed to reach agreement` suggests it's either too slow or logic fails under network partition.
*   Looking at the logs, found the key issue around 15:52:12.
    *   `15:52:12.896278 [LOG] S2 AE prev too new: prevIdx=6 > myLast=1 -> fail, confIdx=2`
    *   This means Leader S1 tried to send logs starting from index 6, but Follower S2's log only went up to index 1. S2 was way behind.
*   My current logic for this mismatch is just `nextIdx--`.
*   The problem: It took almost 5 seconds (from 12.89s to 17.20s) for S1 to find the correct matching point for S2. This linear back-off is way too slow, especially in an unreliable network with RPC drops and re-elections.
*   By the time the leader finds the right index, the test is over or a new election has already disrupted the process.
*   Bug is located in the `sendHeartbeatsOnceLocked` RPC reply handler, specifically the `else` block for unsuccessful `AppendEntries`.

changes
*   The plan is to implement "Fast Backup" optimization.

1. Follower side (`AppendEntries` handler)
*   When an `AppendEntries` RPC fails due to a log mismatch, provide better conflict information in the reply.
*   Case 1: Follower's log is too short (`args.PrevLogIndex > lastIdx`).
    *   Reply with `ConflictIndex = len(rf.log)`. This tells the leader exactly where to start next time.
*   Case 2: Term mismatch at `args.PrevLogIndex`.
    *   Reply with `ConflictTerm` set to the follower's term at that conflicting index.
    *   Find the first index of that `ConflictTerm` in the follower's log and set `ConflictIndex` to that. This lets the leader skip all entries with that bad term.

2. Leader side (RPC reply handler in `sendHeartbeatsOnceLocked`)
*   On a failed reply, stop doing a simple `nextIdx--`.
*   Read the `ConflictTerm` and `ConflictIndex` from the reply.
*   If `ConflictTerm` is -1 (follower's log was just too short), directly set `rf.nextIdx[follower] = reply.ConflictIndex`.
*   If `ConflictTerm` is valid, search its own log for the last entry with that term.
    *   If found, set `nextIdx` to the index right after that.
    *   If not found, just set `nextIdx` to the follower's `ConflictIndex`.

Notes
*   This change is crucial for performance when a follower has been partitioned for a long time and has a significantly diverged or shorter log.
*   The simple `nextIdx--` is correct according to the paper, but too inefficient for the tests. The optimization is necessary.
*   Need to be careful with the index arithmetic, especially with the 1-based indexing and the dummy log entry.

Debug2。6: Follower-side Fast Backup Logic

Goal / Thinking
*   To fix the slow catch-up, the follower needs to give the leader better hints when rejecting an AppendEntries RPC.
*   The previous implementation was too "honest", only replying `Success = false`. It's like saying "wrong" in a guessing game without saying "higher" or "lower".
*   The solution is to properly use `ConflictIndex` and `ConflictTerm` in the reply. This gives the leader a clue to "jump" back instead of stepping back one by one.
*   Two main scenarios to handle on the follower side.

changes
1. Follower's `AppendEntries` handler in `raft.go`
*   **Case A: Follower's log is too short.**
    *   Condition: `args.PrevLogIndex > lastIdx`.
    *   Action: Tell the leader the actual end of my log.
    *   Reply fields: `ConflictIndex = len(rf.log)`, `ConflictTerm = -1`.

*   **Case B: Term mismatch at `PrevLogIndex`.**
    *   Condition: `rf.log[args.PrevLogIndex].Term != args.PrevLogTerm`.
    *   Action: This means the leader has a different history. To speed things up, find the first entry in the follower's conflicting term and tell the leader to jump back before that.
    *   Reply fields:
        *   `ConflictTerm` = the follower's term at `args.PrevLogIndex`.
        *   `ConflictIndex` = the index of the first entry in that conflicting term (found by iterating backwards).

Notes
*   This change makes the follower "smarter". It now provides precise coordinates for the leader.
*   For example, if the leader sends an entry for index 10, but the follower only has up to index 2, instead of 8 RPC round trips, the follower can now reply with `ConflictIndex = 3`. The leader should then know to try from index 3 next.
*   **Next Step**: The follower is now providing the hints, but the leader's `sendHeartbeatsOnceLocked` logic still does a simple `nextIdx--`. The next task is to make the leader understand and use these new hints.
** this is a PERFORMANCE ISSUE

2.7 DEBUG - Solving Log Sync "Crawling" (Step 2: Leader Side)

Goal / Thinking
*   The missing piece: Follower is now providing `ConflictIndex` and `ConflictTerm`, but the Leader is still a "deaf man," ignoring the hints and just doing `nextIdx--`.
*   The goal is to modify the Leader's RPC reply handler to use this conflict information for a direct jump, instead of stepping back one by one.

changes
1. Leader's `sendHeartbeatsOnceLocked` callback
*   The `else` block for when `reply.Success == false` is completely replaced.
*   The old, inefficient `nextIdx--` logic is removed.
*   New logic implemented to handle two main cases based on the follower's reply:

    *   **Case A: Follower log too short.**
        *   Condition: `r.ConflictTerm == -1`.
        *   Action: Directly trust the follower. Set `rf.nextIdx[server] = r.ConflictIndex`.

    *   **Case B: Term mismatch.**
        *   Condition: Follower provides a valid `r.ConflictTerm`.
        *   Action: Search own log backwards for an entry with `r.ConflictTerm`.
        *   If found: The leader might share that history. Set `nextIdx` to the index *after* the last entry of that term to try to align.
        *   If not found: The follower's conflicting term is entirely untrusted. Jump back past it by setting `nextIdx = r.ConflictIndex`.

*   A safety check `if rf.nextIdx[server] < 1 { rf.nextIdx[server] = 1 }` was added to prevent `nextIdx` from becoming invalid.

Notes
*   **Verification:**
    *   Before: `TestFailAgree3B` failed at 16.99s due to slow log sync.
    *   After: `TestFailAgree3B` and `TestUnreliableAgree3B` now pass quickly (e.g., ~2.03s for UnreliableAgree).
*   The fast backup mechanism is confirmed to be highly effective. The leader can now rapidly find the correct log index and synchronize logs even in an unreliable network.
*   Final result: All 3B tests pass, with a total time far below the 600s limit (`ok cs351/raft 53.007s`).
