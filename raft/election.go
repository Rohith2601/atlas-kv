package raft

import (
	"sync"
	"sync/atomic"
)

// ---------------------------------------------------------------------------
// Leader Election
// ---------------------------------------------------------------------------
//
// Election is triggered when a follower or candidate doesn't receive a
// heartbeat from the leader within the election timeout period.
//
// Election flow:
//   1. Node transitions to Candidate state
//   2. Increments currentTerm, votes for self
//   3. Sends RequestVote RPCs to all peers in parallel
//   4. Waits for responses:
//      a. Gets majority → becomes Leader
//      b. Receives AppendEntries from valid leader → becomes Follower
//      c. Election timeout expires → starts new election
//      d. Discovers higher term → becomes Follower

// startElection initiates a new leader election.
// Called when the election timer fires and the node is not the leader.
func (rn *RaftNode) startElection() {
	rn.mu.Lock()

	// Transition to candidate
	rn.becomeCandidate()

	// Capture state for RPC args (so we can release the lock)
	term := rn.currentTerm
	lastLogIndex := rn.lastLogIndex()
	lastLogTerm := rn.lastLogTerm()
	peers := rn.getPeers()

	rn.mu.Unlock()

	// If we're the only node in the cluster, we win immediately
	rn.mu.Lock()
	if len(rn.config.Servers) == 1 {
		rn.becomeLeader()
		rn.mu.Unlock()
		return
	}
	rn.mu.Unlock()

	args := &RequestVoteArgs{
		Term:         term,
		CandidateID:  rn.id,
		LastLogIndex: lastLogIndex,
		LastLogTerm:  lastLogTerm,
	}

	// Track votes using atomic counter for thread safety
	var votesGranted int32 = 1 // Count our own vote
	var votesTotal int32 = 1
	totalPeers := int32(len(peers))

	var once sync.Once

	for _, peerID := range peers {
		go func(pid string) {
			rn.mu.Lock()
			addr, ok := rn.config.Servers[pid]
			rn.mu.Unlock()
			if !ok {
				atomic.AddInt32(&votesTotal, 1)
				return
			}

			reply, err := rn.transport.SendRequestVote(addr, args)
			if err != nil {
				rn.logger.Debugf("RequestVote to %s failed: %v", pid, err)
				atomic.AddInt32(&votesTotal, 1)
				return
			}

			rn.mu.Lock()
			defer rn.mu.Unlock()

			// If we're no longer a candidate (stepped down or won), ignore
			if rn.state != Candidate || rn.currentTerm != term {
				return
			}

			// If the peer has a higher term, step down immediately
			if reply.Term > rn.currentTerm {
				rn.becomeFollower(reply.Term)
				return
			}

			atomic.AddInt32(&votesTotal, 1)

			if reply.VoteGranted {
				granted := atomic.AddInt32(&votesGranted, 1)
				quorum := rn.config.Quorum()

				rn.logger.Debugf("received vote from %s | votes=%d/%d quorum=%d",
					pid, granted, len(rn.config.Servers), quorum)

				// Check if we have a majority
				if int(granted) >= quorum {
					once.Do(func() {
						// Double-check we're still a candidate
						if rn.state == Candidate && rn.currentTerm == term {
							rn.becomeLeader()
						}
					})
				}
			}

			// Check if we've lost (impossible to get majority even if
			// remaining peers all vote yes)
			total := atomic.LoadInt32(&votesTotal)
			remaining := totalPeers + 1 - total
			if int(atomic.LoadInt32(&votesGranted))+int(remaining) < rn.config.Quorum() {
				rn.logger.Infof("election lost | votes=%d/%d",
					atomic.LoadInt32(&votesGranted), total)
				// Don't step down — just let the election timeout and try again
			}
		}(peerID)
	}
}
