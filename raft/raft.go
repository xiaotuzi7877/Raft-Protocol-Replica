package raft

//
// This is an outline of the API that raft must expose to
// the service (or tester). See comments below for
// each of these functions for more details.
//
// rf = Make(...)
//   Create a new Raft server.
// rf.Start(command interface{}) (index, term, isleader)
//   Start agreement on a new log entry
// rf.GetState() (term, isLeader)
//   ask a Raft for its current term, and whether it thinks it is leader
// ApplyMsg
//   Each time a new entry is committed to the log, each Raft peer
//   should send an ApplyMsg to the service (or tester) in the same server.
//

import (
	"sync"
	"sync/atomic"
	"time"

	"math/rand"

	"cs351/labrpc"
)

/*
	1.8 fix: rand global race issue

when s1 and s2 timeout at the same time -> call rand.Seed() -> data race
just add a global lock -> once only one can read rand
*/
var randLock sync.Mutex

// ===== Debug logger =====

const (
	DBG_VOTE = true // vote/election
	DBG_LEAD = true // become/lose leader
	DBG_RPC  = true // RPC
	DBG_HB   = true // HB
	DBG_LOG  = true // log compare
	DBG_WARN = true // warning messg

	//missing timeout
	DBG_TIMR = true // timeout
)

// As each Raft peer becomes aware that successive log entries are
// committed, the peer should send an ApplyMsg to the service (or
// tester) on the same server, via the applyCh passed to Make(). Set
// CommandValid to true to indicate that the ApplyMsg contains a newly
// committed log entry.
type ApplyMsg struct {
	CommandValid bool
	Command      interface{}
	CommandIndex int
}

// 1.1 enable GetState()
type State int

const (
	Follower State = iota
	Candidate
	Leader
)

// 1.4 Log Struct
type LogEntry struct {
	Term    int
	Command interface{}
}

// A Go object implementing a single Raft peer.
type Raft struct {
	mu    sync.Mutex          // Lock to protect shared access to this peer's state
	peers []*labrpc.ClientEnd // RPC end points of all peers

	me   int   // This peer's index into peers[]
	dead int32 // Set by Kill()

	/* Your data here (3A, 3B).
	// Look at the paper's Figure 2 for a description of what
	// state a Raft server must maintain.
	1. Persistent State on all servers
	2. Volatile tstae on all server
	3. Volatile state on Leaders
	*/
	state       State // 1.1 current role
	currentTerm int   // 1.2 current term index
	voteTo      int   // 1.2 who vote to

	electionDeadline time.Time
	HBinterval       time.Duration

	// 1.5 Log
	log []LogEntry

	// 2.1 new struct
	applyCh     chan ApplyMsg
	commitIndex int // max log 1_based
	lastApplied int

	// 2.1 Leader used, for each follower
	nextIdx  []int // next log index be sent
	matchIdx []int // known largest log index

}

// Return currentTerm and whether this server
// believes it is the leader.
func (rf *Raft) GetState() (int, bool) {
	// 1.1 add lock due to asyn!
	rf.mu.Lock()
	defer rf.mu.Unlock()

	// 1.2
	term := rf.currentTerm
	// currentRole := rf.state （not used yet)
	isCurrentL := (rf.state == Leader) //1.2

	if isCurrentL {
		return term, true
	}
	return term, false
}

// 1.1 HF
// for rf var, data race require LOCK!!
func stateIsLNoLock(s State) bool {
	if s == Leader {
		return true
	}
	return false
}

// Example RequestVote RPC arguments structure.
// Field names must start with capital letters!
type RequestVoteArgs struct {
	// Your data here (3A, 3B).

	// 1.3 RequestVote RPC return
	Term         int // candidate's term
	CandidateId  int // candidate's peers index
	LastLogIndex int // candidates's last log index
	LastLogTerm  int // candidates's last log term
}

// Example RequestVote RPC reply structure.
// Field names must start with capital letters!
type RequestVoteReply struct {
	// Your data here (3A).
	// 1.3 RequestVote RPC return
	Term      int  // reciever's current term
	GrantVote bool // wheather to vote to this candidate
}

// Example RequestVote RPC handler.
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	// Your code here (3A, 3B).
	// 1.3
	// lock on
	rf.mu.Lock()
	defer rf.mu.Unlock()

	// current term is set as reply's term
	reply.Term = rf.currentTerm
	reply.GrantVote = false

	//debug
	if DBG_VOTE || DBG_RPC {
		DPrintf("[VOTE] S%d <- S%d RV args: T=%d last=(%d,%d) localT=%d voteTo=%d",
			rf.me, args.CandidateId, args.Term, args.LastLogIndex, args.LastLogTerm, rf.currentTerm, rf.voteTo)
	}

	// if smaller term -> reject
	if args.Term < rf.currentTerm {
		//debug
		if DBG_VOTE {
			DPrintf("[VOTE] S%d reject S%d: smaller term %d < %d",
				rf.me, args.CandidateId, args.Term, rf.currentTerm)
		}
		return
	}

	// if bigger term -> accect, update CurrentT, clear GrantV
	if args.Term > rf.currentTerm {
		/* updated by 1.6 with follower lock logic
		rf.currentTerm = args.Term
		// 1.4 add logic: if term bigger -> become follower
		rf.state = Follower
		rf.voteTo = -1
		*/

		// debug：
		if DBG_VOTE {
			DPrintf("[VOTE] S%d updates term: %d -> %d due to RV from S%d",
				rf.me, rf.currentTerm, args.Term, args.CandidateId)
		}

		// 1.6
		rf.becomeFollowerLocked(args.Term)
		reply.Term = rf.currentTerm
	}

	// 1.5 check update log information
	myIdx, myTerm := rf.lastLogIndexTerm()
	cUpToDate := false
	if args.LastLogTerm > myTerm {
		cUpToDate = true
		if DBG_LOG {
			DPrintf("[LOG] S%d RV compare: cand(last=%d,%d) vs mine(%d,%d) -> cUpToDate=%v",
				rf.me, args.LastLogIndex, args.LastLogTerm, myIdx, myTerm, cUpToDate)
		}
	} else if (args.LastLogTerm == myTerm) && (args.LastLogIndex >= myIdx) {
		cUpToDate = true

		/* 1.8 bug fixed!!
		timeout should not be reset here
		rf.resetElectionDeadline()
		*/
		// debug
		if DBG_VOTE {
			DPrintf("[VOTE] S%d grants vote to S%d at T=%d, reset election deadline=%v",
				rf.me, args.CandidateId, rf.currentTerm, rf.electionDeadline)
		}
	} else {
		// candidate with old log info -> not vote
		cUpToDate = false

		// debug:
		if DBG_VOTE {
			DPrintf("[VOTE] S%d keeps voteTo=%d, cUpToDate=%v -> reject S%d",
				rf.me, rf.voteTo, cUpToDate, args.CandidateId)
		}
	}

	// no vote made in this term
	// update in 1.4: only vote when not vote yet / vote to it and vote when candidate is not older term
	// 1.8 fix: extreme issue: correct logic: (i did notb vote OR i vote you) AND (your log term must be latest)
	if (rf.voteTo == -1 || rf.voteTo == args.CandidateId) && cUpToDate {
		rf.voteTo = args.CandidateId
		reply.GrantVote = true

		// 1.4 reset timeout election
		rf.resetElectionDeadline()

		// Debug:
		if DBG_VOTE {
			DPrintf("[VOTE] S%d *** GRANTED VOTE *** to S%d at T=%d, reset election deadline",
				rf.me, args.CandidateId, rf.currentTerm)
		}
	} // reply term is kept as currentTerm

}

// Example code to send a RequestVote RPC to a server.
// Server is the index of the target server in rf.peers[].
// Expects RPC arguments in args. Fills in *reply with RPC reply,
// so caller should pass &reply.
//
// The types of the args and reply passed to Call() must be
// the same as the types of the arguments declared in the
// handler function (including whether they are pointers).
//
// The labrpc package simulates a lossy network, in which servers
// may be unreachable, and in which requests and replies may be lost.
// Call() sends a request and waits for a reply. If a reply arrives
// within a timeout interval, Call() returns true; otherwise
// Call() returns false. Thus Call() may not return for a while.
// A false return can be caused by a dead server, a live server that
// can't be reached, a lost request, or a lost reply.
//
// Call() is guaranteed to return (perhaps after a delay) *except* if the
// handler function on the server side does not return.  Thus there
// is no need to implement your own timeouts around Call().
//
// Look at the comments in ../labrpc/labrpc.go for more details.
func (rf *Raft) sendRequestVote(server int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	ok := rf.peers[server].Call("Raft.RequestVote", args, reply)
	return ok
}

// The service using Raft (e.g. a k/v server) wants to start
// agreement on the next command to be appended to Raft's log. If this
// server isn't the leader, returns false. Otherwise start the
// agreement and return immediately. There is no guarantee that this
// command will ever be committed to the Raft log, since the leader
// may fail or lose an election. Even if the Raft instance has been killed,
// this function should return gracefully.
//
// The first return value is the index that the command will appear at
// if it's ever committed. The second return value is the current
// term. The third return value is true if this server believes it is
// the leader.
func (rf *Raft) Start(command interface{}) (int, int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	/* update by 2.4 remove here
	index := -1
	term := rf.currentTerm
	isLeader := (rf.state == Leader)
	*/

	// Your code here (3B).
	// 2.4 None Leader return false
	if rf.state != Leader {
		return -1, rf.currentTerm, false
	}

	// 2.4 add local log -> LogEntry
	entry := LogEntry{
		Term:    rf.currentTerm,
		Command: command,
	}
	rf.log = append(rf.log, entry)
	/* calculate index
	GO: log is 0-based, but index is 1-based
	assume: log[0] dummy entry --> new element at log[len-1] -> index = len-1
	*/
	newIndex := len(rf.log) - 1
	term := rf.currentTerm

	// update Leader's state
	rf.matchIdx[rf.me] = newIndex
	rf.nextIdx[rf.me] = newIndex + 1

	// Debug
	if DBG_LOG {
		DPrintf("[START] S%d append cmd at idx=%d term=%d", rf.me, newIndex, term)
	}

	/*2.4 initate replication right away!
	reuse sendHeartbeatsOnceLocked()
		cannot block here, otherwise deadlock
		--> for each peer init goroutine --> non-blocking
	*/

	rf.sendHeartbeatsOnceLocked()

	return newIndex, term, true
}

// The tester doesn't halt goroutines created by Raft after each test,
// but it does call the Kill() method. Your code can use killed() to
// check whether Kill() has been called. The use of atomic avoids the
// need for a lock.
//
// The issue is that long-running goroutines use memory and may chew
// up CPU time, perhaps causing later tests to fail and generating
// confusing debug output. Any goroutine with a long-running loop
// should call killed() to check whether it should stop.
func (rf *Raft) Kill() {
	atomic.StoreInt32(&rf.dead, 1)
	// Your code here, if desired.
}

func (rf *Raft) killed() bool {
	z := atomic.LoadInt32(&rf.dead)
	return z == 1
}

// The ticker go routine starts a new election if this peer hasn't received
// heartsbeats recently.
func (rf *Raft) ticker() {
	for rf.killed() == false {

		// Your code here to check if a leader election should
		// be started and to randomize sleeping time using
		// time.Sleep().

		// 1.4 timeout election raised
		time.Sleep(25 * time.Millisecond) // small time interval check

		rf.mu.Lock()
		// only non-Leader triggle timeout election
		if rf.state != Leader && time.Now().After(rf.electionDeadline) {
			// debug information
			if DBG_TIMR {
				DPrintf("[TIMR] S%d election timeout at T%d (deadline=%v) -> start election",
					rf.me, rf.currentTerm, rf.electionDeadline)
			}

			rf.startElectionLocked()
		}
		rf.mu.Unlock()

	}
}

// 1.4 HP: election fulfill (only under locked)
func (rf *Raft) startElectionLocked() {
	// term +1  → candidate → vote myself
	rf.currentTerm++
	rf.state = Candidate
	rf.voteTo = rf.me
	rf.resetElectionDeadline() // reset

	termAtStart := rf.currentTerm
	numPeers := len(rf.peers)
	need := numPeers/2 + 1 // majority calculation

	// vote myself
	votes := 1

	// 1.4 attain log
	myIdx, myTerm := rf.lastLogIndexTerm()

	// Debug
	if DBG_VOTE || DBG_LOG {
		DPrintf("[VOTE] S%d start election T=%d need=%d last=(idx=%d,term=%d)",
			rf.me, termAtStart, need, myIdx, myTerm)
	}

	// send RequestVote
	for peer := 0; peer < numPeers; peer++ {
		if peer == rf.me {
			continue
		}
		args := &RequestVoteArgs{
			Term:        termAtStart,
			CandidateId: rf.me,
			// 1.5 debug: update current latest log
			LastLogIndex: myIdx,
			LastLogTerm:  myTerm,
		}
		reply := &RequestVoteReply{}

		// debug:
		if DBG_RPC {
			DPrintf("[RPC] S%d -> S%d RequestVote send T=%d last=(%d,%d)",
				rf.me, peer, termAtStart, myIdx, myTerm)
		}

		// initiate goroutine for each RPC
		go func(server int, a *RequestVoteArgs, r *RequestVoteReply) {
			ok := rf.sendRequestVote(server, a, r)
			if !ok {
				// debug:
				if DBG_RPC {
					DPrintf("[RPC] S%d <- S%d RequestVote timeout/no-reply T=%d",
						rf.me, server, a.Term)
				}
				return
			}

			rf.mu.Lock()
			defer rf.mu.Unlock()

			// term changed -> term cancled
			if rf.currentTerm != termAtStart {
				// debug:
				if DBG_VOTE {
					DPrintf("[VOTE] S%d drop stale vote from S%d: localT=%d argT=%d",
						rf.me, server, rf.currentTerm, a.Term)
				}
				return
			}

			// larger term from others
			if r.Term > rf.currentTerm {
				/* udpdate by 1.6 using general lock
				rf.currentTerm = r.Term
				rf.state = Follower
				rf.voteTo = -1
				rf.resetElectionDeadline()
				*/

				// debug:
				if DBG_VOTE {
					DPrintf("[VOTE] S%d sees higher T=%d from S%d (rv-reply) -> Follower",
						rf.me, r.Term, server)
				}

				rf.becomeFollowerLocked(r.Term)
				return
			}
			if r.GrantVote {
				votes++

				// debug:
				if DBG_VOTE {
					DPrintf("[VOTE] S%d got VOTE from S%d at T=%d (votes=%d/%d)",
						rf.me, server, rf.currentTerm, votes, need)
				}

				// majority →  Leader
				if rf.state == Candidate && votes >= need {
					rf.state = Leader

					// Debug:
					if DBG_LEAD {
						DPrintf("[LEAD] S%d achieved majority at T=%d -> Leader (votes=%d)",
							rf.me, rf.currentTerm, votes)
					}

					//2.1 call helper
					rf.initLeaderVolatileLocked()

					// 1.6 send HB to each other now!
					rf.sendHeartbeatsOnceLocked()

					// start HB
					termAtWin := rf.currentTerm
					go rf.leaderHeartbeats(termAtWin)
				}
			} else { // Debug logic: if not vote
				if DBG_VOTE {
					DPrintf("[VOTE] S%d got REJECT from S%d at T=%d (reply.Term=%d)",
						rf.me, server, rf.currentTerm, r.Term)
				}
			}
		}(peer, args, reply)

	}
}

// 1.4 AppendEntries Heartbeat RPC
type AppendEntriesArgs struct {
	Term     int
	LeaderId int

	// 2.2 new add
	// log replica
	// 2.4 debug finallllll fix: AAAAAA！ all fault here!!!!!!!!
	PrevLogIdx  int
	PrevLogTerm int
	Entries     []LogEntry

	LeaderCommit int
}

type AppendEntriesReply struct {
	Term    int
	Success bool

	// 2.2 new add: reserver for quick downgrade
	ConflictTerm  int
	ConflictIndex int
}

func (rf *Raft) sendAppendEntries(server int, args *AppendEntriesArgs, reply *AppendEntriesReply) bool {
	return rf.peers[server].Call("Raft.AppendEntries", args, reply)
}

func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	reply.Term = rf.currentTerm
	reply.Success = false

	//2.1 add
	reply.ConflictTerm = -1
	reply.ConflictIndex = 0

	// debug
	if DBG_HB || DBG_RPC {
		DPrintf("[HB] S%d <- S%d AE(heartbeat) T=%d localT=%d state=%v",
			rf.me, args.LeaderId, args.Term, rf.currentTerm, rf.state)
	}

	// smaller term: reject
	if args.Term < rf.currentTerm {
		// debug
		if DBG_HB {
			DPrintf("[HB] S%d reject HB from S%d: smaller term %d < %d",
				rf.me, args.LeaderId, args.Term, rf.currentTerm)
		}

		return
	}

	// bigger term: accept and update
	if args.Term > rf.currentTerm {

		//rf.currentTerm = args.Term (updated by 1.6)

		if DBG_HB {
			DPrintf("[HB] S%d updates term: %d -> %d due to HB from S%d",
				rf.me, rf.currentTerm, args.Term, args.LeaderId)
		}

		// 1.6
		rf.becomeFollowerLocked(args.Term)

	}
	// become follower as soon as recieve HB
	rf.state = Follower
	rf.resetElectionDeadline()

	reply.Term = rf.currentTerm
	// reply.Success = true

	/* 2.2 new add:

	 */
	// check prevLogIndex / prevLogTerm
	lastIdx, _ := rf.lastLogIndexTerm()

	// if leader's prev index is beyond my last log
	// -> missing entries --》 fail
	if args.PrevLogIdx > lastIdx {
		// basic conflict reply
		reply.ConflictTerm = -1
		reply.ConflictIndex = lastIdx + 1
		if DBG_LOG {
			DPrintf("[LOG] S%d AE prev too new: prevIdx=%d > myLast=%d -> fail, confIdx=%d",
				rf.me, args.PrevLogIdx, lastIdx, reply.ConflictIndex)
		}
		return
	}

	// if prevIdx is in range & term ！match -> conflict
	/* debug 2.6!!! Time out issue
	directly telll Leader len(log) to locate me next time
	--》 using ConfictIndex instead of ++ nextIndex by RPC
	*/
	if args.PrevLogIdx > 0 { // dummy entry
		myPrevTerm := rf.log[args.PrevLogIdx].Term
		if myPrevTerm != args.PrevLogTerm {
			//send back my term and index (not optimized)
			reply.ConflictTerm = myPrevTerm
			// remove by 2.6 debug: reply.ConflictIndex = args.PrevLogIdx
			idx := args.PrevLogIdx // 2.6 back up inside log --> start of this term
			for idx > 0 && rf.log[idx].Term == myPrevTerm {
				idx--
			}
			reply.ConflictIndex = idx + 1

			if DBG_LOG {
				DPrintf("[LOG] S%d AE term mismatch from leader %d: prev=(%d,%d) vs mine(%d,%d) -> fail, confTerm=%d confIdx=%d",
					rf.me, args.LeaderId, args.PrevLogIdx, args.PrevLogTerm, args.PrevLogIdx, myPrevTerm,
					reply.ConflictTerm, reply.ConflictIndex)
			}
			return
		}
	}

	// reach here means prev matches -->  align / append
	nextPos := args.PrevLogIdx + 1
	i := 0
	// if mismatch, cut log
	for i < len(args.Entries) && (nextPos+i) <= lastIdx {
		if rf.log[nextPos+i].Term != args.Entries[i].Term {
			if DBG_LOG {
				DPrintf("[LOG] S%d truncate from %d (oldLast=%d) due to mismatch at pos=%d",
					rf.me, nextPos+i, lastIdx, nextPos+i)
			}
			rf.log = rf.log[:nextPos+i]
			break
		}
		i++
	}

	for ; i < len(args.Entries); i++ {
		rf.log = append(rf.log, args.Entries[i])
	}

	// refresh lastIdx
	lastIdx, _ = rf.lastLogIndexTerm()

	/* 2.3 new
	advance commit index only up to what really have
	* recompute lastIdx, derive lastNewIndex = prev + len(entries)
	* compute newCommit = min(LeaderCommit, lastNewIndex) when greater leaderocommit

	deleted:
	// use leaderCommit to move commitIndex forward
	if args.LeaderCommit < lastIdx {
			rf.commitIndex = args.LeaderCommit
		} else {
			rf.commitIndex = lastIdx
		}
		if DBG_LOG {
			DPrintf("[LOG] S%d set commitIndex=%d (leaderCommit=%d, lastIdx=%d)",
				rf.me, rf.commitIndex, args.LeaderCommit, lastIdx)
		}
	*/
	lastNewIndex := args.PrevLogIdx + len(args.Entries)
	if lastNewIndex > lastIdx {
		lastNewIndex = lastIdx
	}

	if args.LeaderCommit > rf.commitIndex {
		// take min(LeaderCommit, lastNewIndex
		newCommit := args.LeaderCommit
		if lastNewIndex < newCommit {
			newCommit = lastNewIndex
		}
		if newCommit > rf.commitIndex {
			rf.commitIndex = newCommit
			// debug
			if DBG_LOG {
				DPrintf("[LOG] S%d commitIndex=%d (leaderCommit=%d, lastNew=%d, lastIdx=%d)",
					rf.me, rf.commitIndex, args.LeaderCommit, lastNewIndex, lastIdx)
			}
		}
	}

	reply.Success = true

	// debug
	if DBG_TIMR || DBG_HB {
		DPrintf("[TIMR] S%d accepted HB from S%d at T=%d, reset election deadline=%v",
			rf.me, args.LeaderId, rf.currentTerm, rf.electionDeadline)
	}
}

// 1.4 HP: track term change
func (rf *Raft) leaderHeartbeats(term int) {
	// if leader not same term
	for {
		time.Sleep(rf.HBinterval)

		rf.mu.Lock()
		// stop sending Heartbeat
		if rf.state != Leader || rf.currentTerm != term || rf.killed() {
			// debug
			if DBG_LEAD {
				DPrintf("[LEAD] S%d stop heartbeats: state=%v localT=%d startT=%d killed=%v",
					rf.me, rf.state, rf.currentTerm, term, rf.killed())
			}

			rf.mu.Unlock()
			return
		}

		// debug:
		if DBG_HB {
			DPrintf("[HB] S%d broadcast heartbeat at T=%d", rf.me, rf.currentTerm)
		}

		// sending Heartbeats to other peers
		numPeers := len(rf.peers)

		/* 2.2 add feature:
		heartbeat ae with per-peer prev index and simple higher-term fallback
		* grab lastIdx once and compute each peer’s prevIdx
		* build AppendEntries with empty entries as heartbeat
			--> fill in prevTerm and leaderCommit
		* if the reply term >  mine --> step down to follower
		*/
		for peer := 0; peer < numPeers; peer++ {
			if peer == rf.me {
				continue
			}

			/*commented by 2.4 debug
			--> wrong message in struct
			--> recover this part to see if works?
			*/
			// override with nextIndex[p]-1 if it looks valid
			//lastIdx, _ := rf.lastLogIndexTerm()
			nextIdx := rf.nextIdx[peer]
			prevLogIndex := nextIdx - 1
			// debug 2.4 prevIdx := lastIdx

			/* commented by 2.4 debug
			if rf.nextIDX != nil && p >= 0 && p < len(rf.nextIDX) && rf.nextIDX[p] > 0 {
			                prevIdx = rf.nextIDX[p] - 1
			            if rf.nextIDX != nil && peer >= 0 && peer < len(rf.nextIDX) && rf.nextIDX[peer] > 0 {
			                prevIdx = rf.nextIDX[peer] - 1
			            }

						if prevIdx < 0 {
							prevIdx = 0
						}
						// this prevIdx's term
			            prevTerm := rf.log[prevIdx].Term */

			// 2.4 debug add new:
			if prevLogIndex < 0 {
				prevLogIndex = 0
			}

			// 2.4 debug calculate PrevLogTerm
			prevLogTerm := 0
			// 安全检查，防止越界
			if prevLogIndex < len(rf.log) {
				prevLogTerm = rf.log[prevLogIndex].Term
			}

			// core 2.4 debug for wrong Var
			args := &AppendEntriesArgs{
				Term:     rf.currentTerm,
				LeaderId: rf.me,

				// 2.2 add & 2.4 debug
				PrevLogIdx:   prevLogIndex,
				PrevLogTerm:  prevLogTerm,
				Entries:      nil,
				LeaderCommit: rf.commitIndex,
			}
			reply := &AppendEntriesReply{}

			go func(server int, a *AppendEntriesArgs, r *AppendEntriesReply) {
				ok := rf.sendAppendEntries(server, a, r)
				if !ok {
					// debug
					if DBG_RPC {
						DPrintf("[RPC] S%d -> S%d HB timeout/no-reply T=%d",
							rf.me, server, a.Term)
					}
					return
				}
				rf.mu.Lock()
				defer rf.mu.Unlock()

				// recieve great term -> degrade
				if r.Term > rf.currentTerm {
					/* update by 1.6 using general Lock
					rf.currentTerm = r.Term
					rf.state = Follower
					rf.voteTo = -1
					rf.resetElectionDeadline()
					*/

					//debug
					if DBG_LEAD {
						DPrintf("[LEAD] S%d sees higher T=%d from S%d (HB-reply) -> Follower",
							rf.me, r.Term, server)
					}
					rf.becomeFollowerLocked(r.Term)

					return
				}

			}(peer, args, reply)
		}
		rf.mu.Unlock()
	}
}

// 2.2 new Helper: printing log
func (rf *Raft) termAt(idx int) int {
	if idx < 0 || idx >= len(rf.log) {
		return -1
	}
	return rf.log[idx].Term
}

// The service or tester wants to create a Raft server. The ports
// of all the Raft servers (including this one) are in peers[]. This
// server's port is peers[me]. All the servers' peers[] arrays
// have the same order. applyCh is a channel on which the
// tester or service expects Raft to send ApplyMsg messages.
// Make() must return quickly, so it should start goroutines
// for any long-running work.
func Make(peers []*labrpc.ClientEnd, me int, applyCh chan ApplyMsg) *Raft {
	rf := &Raft{}
	rf.peers = peers
	rf.me = me
	// 2.5 added
	rf.applyCh = applyCh

	// Your initialization code here (2A, 2B, 2C).

	// 1.5 debug: reserve for 1B

	// Your initialization code here (3A, 3B).
	// 1.3 initialized as not voted yet == -1
	rf.voteTo = -1
	// 1.4
	rf.state = Follower
	rf.currentTerm = 0

	// 1.4 set heartbeat
	rf.HBinterval = 130 * time.Millisecond

	// 2.5 initialize log with dummy entry at index 0
	if len(rf.log) == 0 {
		rf.log = append(rf.log, LogEntry{Term: 0})
	}

	rf.resetElectionDeadline()

	// debug
	if DBG_TIMR {
		DPrintf("[TIMR] S%d init: state=%v term=%d voteTo=%d HBT=%v nextElection=%v",
			rf.me, rf.state, rf.currentTerm, rf.voteTo, rf.HBinterval, rf.electionDeadline)
	}

	// 1.4 check election needed?
	go rf.ticker()

	// 2.5 start goroutine
	go rf.checkIfStale()

	return rf
}

/*
2.5 new HP: a dead loop check if lastApplied < commitIndex
if yes, apply to state machine via applyCh
*/
func (rf *Raft) checkIfStale() {
	for !rf.killed() {
		// 2.5 debug: prevent full cpu
		time.Sleep(10 * time.Millisecond)
		rf.mu.Lock()

		/* 2.5 DEBUG!
		now: lock -> copy -> unlock -> send -> lock -> copy
		this definietly leads to high capacity of CPU, too heacy!

		so reduce workflow, copy multiple log under lock, then unlock -> send multiple


		// if update  to newst commitIndex --> unlock & sleep
		if rf.lastApplied >= rf.commitIndex {
			rf.mu.Unlock()
			// wait for some time
			time.Sleep(10 * time.Millisecond)
			continue
		}

		rf.lastApplied++

		// fetch log content to send
		msg := ApplyMsg{
			CommandValid: true,
			Command:      rf.log[rf.lastApplied].Command,
			CommandIndex: rf.lastApplied,
		}

		// debug
		if DBG_LOG {
			DPrintf("[APPL] S%d apply log at idx=%d term=%d cmd=%v",
				rf.me, rf.lastApplied, rf.log[rf.lastApplied].Term, rf.log[rf.lastApplied].Command)
		}

		rf.mu.Unlock()

		// send to applyCh without lock!!!
		rf.applyCh <- msg
		*/

		if rf.lastApplied < rf.commitIndex {
			// lastApplied, commitIndex --> send all log
			var msgs []ApplyMsg
			start := rf.lastApplied + 1
			end := rf.commitIndex

			// struct message
			for i := start; i <= end; i++ {
				msg := ApplyMsg{
					CommandValid: true,
					Command:      rf.log[i].Command,
					CommandIndex: i, // indedx of log
				}
				msgs = append(msgs, msg)
			}

			// update lastApplied
			rf.lastApplied = end
			rf.mu.Unlock()

			// send
			for _, msg := range msgs {
				rf.applyCh <- msg
				// Debug
				if DBG_LOG {
					DPrintf("[APPLY] S%d applied index %d cmd %v", rf.me, msg.CommandIndex, msg.Command)
				}
			}
		} else {
			rf.mu.Unlock()
		}

	}
}

// 1.4 HP random timeout Election & reset func
func randomizedElectionTimeout() time.Duration {
	// 1.8 fix: rand lock
	randLock.Lock()

	rand.Seed(time.Now().UnixNano())
	// 750~1050ms > 120ms prevent tricking
	ms := time.Duration(750+rand.Intn(301)) * time.Millisecond

	randLock.Unlock()

	return ms
}

func (rf *Raft) resetElectionDeadline() {
	// no lock
	rf.electionDeadline = time.Now().Add(randomizedElectionTimeout())
}

// 1.5 HP: get lasted log information
func (rf *Raft) lastLogIndexTerm() (int, int) {
	n := len(rf.log)
	if n == 0 {
		return 0, 0
	}
	// 2.1 update: 1-based last log index
	lastIdx := n - 1
	//lastTerm := rf.log[n-1].Term
	lastTerm := rf.log[lastIdx].Term
	return lastIdx, lastTerm
}

// 1.6 Onlock the follower -> only when bigger term to update
func (rf *Raft) becomeFollowerLocked(term int) {
	// old term for debug info
	oldTerm := rf.currentTerm

	if term > rf.currentTerm {
		rf.currentTerm = term
	}
	rf.state = Follower
	rf.voteTo = -1
	rf.resetElectionDeadline()

	// 2.1 Update: downgrade as follower, clean leader-only txt
	rf.nextIdx = nil
	rf.matchIdx = nil

	// debug
	if DBG_LEAD {
		DPrintf("[LEAD] S%d become Follower: T %d -> %d, voteTo=-1, deadline=%v",
			rf.me, oldTerm, rf.currentTerm, rf.electionDeadline)
	}
}

// 2.1 New helper - after winning major vote
func (rf *Raft) initLeaderVolatileLocked() {
	// init nextIndex/macthIndex after become leader
	np := len(rf.peers)
	// 2.4 debug fix
	rf.nextIdx = make([]int, np)
	rf.matchIdx = make([]int, np)

	lastIdx, _ := rf.lastLogIndexTerm()
	for i := 0; i < np; i++ {
		rf.nextIdx[i] = lastIdx + 1
		rf.matchIdx[i] = 0
	}
	// macth own last log
	rf.matchIdx[rf.me] = lastIdx
}

// 1.6 Sent heartbeat when become leader
func (rf *Raft) sendHeartbeatsOnceLocked() {
	// 2.4 debug: remove locking -> Start already locked
	/*
		rf.mu.Lock()
		defer rf.mu.Unlock()
	*/

	// 2.4 if state changed -> return
	if rf.state != Leader {
		return
	}

	// send heartbeat
	term := rf.currentTerm
	leaderId := rf.me

	//debug
	if DBG_HB {
		DPrintf("[HB] S%d immediate HB broadcast at T=%d (just became leader)", rf.me, term)
	}

	for peer := 0; peer < len(rf.peers); peer++ {
		if peer == leaderId {
			continue
		}

		/*commented by 2.4 debug*/
		/* // 2.2: calc nextIndex based on prev
		   lastIdx, _ := rf.lastLogIndexTerm()
		   prevIdx := lastIdx
		   if rf.nextIDX != nil && peer >= 0 && peer < len(rf.nextIDX) && rf.nextIDX[peer] > 0 {
		       prevIdx = rf.nextIDX[peer] - 1
		   }
		   prevTerm := rf.termAt(prevIdx) */

		// 2.4 new l0gic: which log to calc.
		nextIdx := rf.nextIdx[peer]

		// 2.4 when nextIndex < len(log) --> new log to send
		// else: empty heartbeat
		var entries []LogEntry
		if nextIdx < len(rf.log) {
			// slice latest log from nextIdx
			entries = rf.log[nextIdx:]
		} else {
			entries = nil
		}

		prevLogIndex := nextIdx - 1
		if prevLogIndex < 0 {
			prevLogIndex = 0
		}
		prevLogTerm := rf.log[prevLogIndex].Term

		args := &AppendEntriesArgs{
			Term:     term,
			LeaderId: leaderId,

			// 2.2 new args
			PrevLogIdx:   prevLogIndex,
			PrevLogTerm:  prevLogTerm,
			Entries:      entries, // heartbeat
			LeaderCommit: rf.commitIndex,
		}
		reply := &AppendEntriesReply{}

		// go routine for new term
		// update in 2.2
		go func(server int, a *AppendEntriesArgs, r *AppendEntriesReply) {
			// 2.4 debugging
			if DBG_RPC {
				DPrintf("[RPC] S%d -> S%d AE-Replicate entriesLen=%d", leaderId, server, len(args.Entries))
			}

			ok := rf.sendAppendEntries(server, a, r)
			// change during debug!
			// issue: ok == true -> RPC sucess -> sucess message
			if !ok {
				return
			}

			// unlock for scyn in new goroutine
			rf.mu.Lock()
			defer rf.mu.Unlock()

			// 2.4 check stale reply
			if rf.currentTerm != a.Term || rf.state != Leader {
				return
			}

			// find higher tern -> step down
			if r.Term > rf.currentTerm {
				// debug
				if DBG_LEAD {
					DPrintf("[LEAD] S%d loses leadership by reply T=%d from S%d",
						leaderId, r.Term, server)
				}
				rf.becomeFollowerLocked(r.Term)
				return
				// 2.2 delete rf.currentTerm = reply.Term
				// 2.2 delete  rf.state = Follower
				// 2.2 deleter f.voteTo = -1
			}

			/*2.7 DEBUGL: carry follower conflict hints to jump back quicker */
			if reply.Success {
				newMatch := a.PrevLogIdx + len(a.Entries)
				if newMatch > rf.matchIdx[server] {
					rf.matchIdx[server] = newMatch
					rf.nextIdx[server] = newMatch + 1
				}

				lastLogIdx := len(rf.log) - 1
				for N := lastLogIdx; N > rf.commitIndex; N-- {
					// count replica number
					count := 1
					for i := 0; i < len(rf.peers); i++ {
						if i == rf.me {
							continue
						}
						if rf.matchIdx[i] >= N {
							count++
						}
					}
					if count > len(rf.peers)/2 {
						if rf.log[N].Term == rf.currentTerm {
							rf.commitIndex = N
							if DBG_LEAD {
								DPrintf("[LEAD] S%d advance commitIndex to %d", rf.me, rf.commitIndex)
							}
						}
						break
					}
				}

			} else {
				//Debug 2.7 add: Fail -> Optimized Backtracking (US10)

				/* Optimization Logic!
				    not nextIdx-- --> ConflictTerm/Index from Follower.

				   1.Follower len < Leader len (ConflictTerm = -1)
				           -> Simply set nextIdx = ConflictIndex

				   2. Term mismatch (Follower has valid ConflictTerm)
				           -> search Leader's log's ConflictTerm.
				           -> found: set nextIdx to be just AFTER the last entry of that term.
				           -> NOT found: skip Follower's whole term -> nextIdx = ConflictIndex.
				*/

				// 1.
				if r.ConflictTerm == -1 {
					rf.nextIdx[server] = r.ConflictIndex
				} else {
					// 2. search for ConflictTerm in my log
					lastEntryInTerm := -1

					for i := len(rf.log) - 1; i >= 0; i-- {
						if rf.log[i].Term == r.ConflictTerm {
							lastEntryInTerm = i
							break
						}
					}

					if lastEntryInTerm != -1 {
						rf.nextIdx[server] = lastEntryInTerm + 1
					} else {
						// don't have this term --> follower's whole term is garbage
						rf.nextIdx[server] = r.ConflictIndex
					}
				}

				// Safety Check:
				if rf.nextIdx[server] < 1 {
					rf.nextIdx[server] = 1
				}

				// Debug
				if DBG_LOG {
					DPrintf("[LOG] S%d <- S%d Conflict: T=%d Idx=%d. Adjusted nextIdx to %d",
						leaderId, server, r.ConflictTerm, r.ConflictIndex, rf.nextIdx[server])
				}
			}
		}(peer, args, reply)
	}
}
