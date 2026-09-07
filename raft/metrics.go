package raft

func (rn *RaftNode) sendRequestVote(address string, args *RequestVoteArgs) (*RequestVoteReply, error) {
	rn.mu.Lock()
	rn.rpcCount++
	rn.mu.Unlock()
	reply, err := rn.transport.SendRequestVote(address, args)
	if err != nil {
		rn.mu.Lock()
		rn.rpcFailures++
		rn.mu.Unlock()
	}
	return reply, err
}

func (rn *RaftNode) sendAppendEntries(address string, args *AppendEntriesArgs) (*AppendEntriesReply, error) {
	rn.mu.Lock()
	rn.rpcCount++
	rn.mu.Unlock()
	reply, err := rn.transport.SendAppendEntries(address, args)
	if err != nil {
		rn.mu.Lock()
		rn.rpcFailures++
		rn.mu.Unlock()
	}
	return reply, err
}

func (rn *RaftNode) sendSnapshotRPC(address string, args *InstallSnapshotArgs) (*InstallSnapshotReply, error) {
	rn.mu.Lock()
	rn.rpcCount++
	rn.mu.Unlock()
	reply, err := rn.transport.SendInstallSnapshot(address, args)
	if err != nil {
		rn.mu.Lock()
		rn.rpcFailures++
		rn.mu.Unlock()
	}
	return reply, err
}