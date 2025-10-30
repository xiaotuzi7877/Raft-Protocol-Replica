1.1 Role: State = follower/candidate/leader
1. make a simple enum State with iota for three roles (0, 1, 2): Follower,Candidate, Leader. Names are very clear.
2. In Raft struct, I add a field state State.
In Make(...), I don’t set it explicitly. I rely on Go zero value. Because Follower is 0, it works. But readability is not good. Later I can change to explicit set.

In GetState(), I lock, read state, and return isLeader := (state == Leader). To look like beginner style, I write a bit verbose (more local vars, an extra if, etc.).

I add a small helper stateIsLeaderNoLock. The name is long, and not really necessary now. I call it only when the lock is already held, so no double locking. This helper is also something we can improve later.
