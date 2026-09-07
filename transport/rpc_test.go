package transport_test

import (
	"sync"
	"testing"

	"github.com/rohith/atlas-kv/raft"
	"github.com/rohith/atlas-kv/storage"
	"github.com/rohith/atlas-kv/transport"
)

func TestTCPTransportSupportsConcurrentRPCs(t *testing.T) {
	dir := t.TempDir()
	store, err := storage.NewFileStorage(dir)
	if err != nil {
		t.Fatalf("create storage: %v", err)
	}
	defer store.Close()

	config := &raft.ClusterConfig{Servers: map[string]string{"node1": "127.0.0.1:0"}}
	node := raft.NewRaftNode("node1", config, transport.NewTCPTransport(), store, make(chan raft.ApplyMsg, 32))
	server := transport.NewRPCServer(node, raft.NewLogger("transport-test"))
	if err := server.Start("127.0.0.1:0"); err != nil {
		t.Fatalf("start RPC server: %v", err)
	}
	defer server.Stop()

	client := transport.NewTCPTransport()
	defer client.Close()
	address := server.Address()

	var wg sync.WaitGroup
	errs := make(chan error, 64)
	for i := 0; i < cap(errs); i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			reply, err := client.SendAppendEntries(address, &raft.AppendEntriesArgs{Term: 1, LeaderID: "leader"})
			if err != nil {
				errs <- err
				return
			}
			if !reply.Success {
				errs <- errUnexpectedReply{}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Errorf("concurrent RPC failed: %v", err)
	}
}

type errUnexpectedReply struct{}

func (errUnexpectedReply) Error() string { return "unexpected unsuccessful AppendEntries reply" }
