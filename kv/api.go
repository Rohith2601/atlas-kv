package kv

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rohith/atlas-kv/raft"
)

// HTTPServer provides the client-facing HTTP REST API.
type HTTPServer struct {
	httpServer *http.Server
	node       *raft.RaftNode
	sm         *StateMachine
	logger     *raft.Logger
	nodeID     string
	httpAddr   string
	wg         sync.WaitGroup
	requests   atomic.Uint64
	inFlight   atomic.Int64
	latencyNS  atomic.Uint64
}

// NewHTTPServer creates a new REST API server.
func NewHTTPServer(nodeID string, httpAddr string, node *raft.RaftNode, sm *StateMachine) *HTTPServer {
	return &HTTPServer{
		nodeID:   nodeID,
		httpAddr: httpAddr,
		node:     node,
		sm:       sm,
		logger:   raft.NewLogger(nodeID + "-http"),
	}
}

// Start launches the HTTP listener.
func (s *HTTPServer) Start() error {
	mux := http.NewServeMux()

	mux.HandleFunc("/kv/", s.handleKV)
	mux.HandleFunc("/config", s.handleConfig)
	mux.HandleFunc("/watch", s.handleWatch)
	mux.HandleFunc("/flags", s.handleFlags)
	mux.HandleFunc("/flags/", s.handleFlags)
	mux.HandleFunc("/metrics", s.handleMetrics)
	mux.HandleFunc("/cluster/status", s.handleClusterStatus)
	mux.HandleFunc("/cluster/add", s.handleAddServer)
	mux.HandleFunc("/cluster/remove", s.handleRemoveServer)
	mux.HandleFunc("/healthz", s.handleHealthz)

	s.httpServer = &http.Server{
		Addr:        s.httpAddr,
		Handler:     s.metricsMiddleware(mux),
		ReadTimeout: 10 * time.Second,
		// A watch is a long-lived SSE response, so it must not inherit a short
		// write deadline intended for ordinary request/response handlers.
		WriteTimeout: 0,
	}

	listener, err := net.Listen("tcp", s.httpAddr)
	if err != nil {
		return fmt.Errorf("listen HTTP on %s: %w", s.httpAddr, err)
	}

	s.logger.Infof("HTTP API server listening on %s", s.httpAddr)

	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		if err := s.httpServer.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			s.logger.Errorf("HTTP server error: %v", err)
		}
	}()

	return nil
}

func (s *HTTPServer) metricsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started := time.Now()
		s.inFlight.Add(1)
		defer func() {
			s.inFlight.Add(-1)
			s.requests.Add(1)
			s.latencyNS.Add(uint64(time.Since(started)))
		}()
		next.ServeHTTP(w, r)
	})
}

// Stop shuts down the HTTP server.
func (s *HTTPServer) Stop() error {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	err := s.httpServer.Shutdown(ctx)
	s.wg.Wait()
	return err
}

type PutRequest struct {
	Value      string `json:"value"`
	ClientID   string `json:"client_id,omitempty"`
	RequestID  uint64 `json:"request_id,omitempty"`
	TTLSeconds int64  `json:"ttl_seconds,omitempty"`
}

const (
	maxKeySize   = 1024
	maxValueSize = 1024 * 1024
)

type KVResponse struct {
	Key            string `json:"key,omitempty"`
	Value          string `json:"value,omitempty"`
	Success        bool   `json:"success"`
	Error          string `json:"error,omitempty"`
	Leader         string `json:"leader,omitempty"`
	LeaseExpiresAt int64  `json:"lease_expires_at_unix_nano,omitempty"`
}

// handleKV routes GET, PUT, and DELETE on /kv/{key}.
func (s *HTTPServer) handleKV(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimPrefix(r.URL.Path, "/kv/")
	if key == "" {
		http.Error(w, `{"error":"key cannot be empty"}`, http.StatusBadRequest)
		return
	}
	if len(key) > maxKeySize {
		s.writeJSON(w, http.StatusRequestEntityTooLarge, KVResponse{Error: "key exceeds 1 KB limit"})
		return
	}

	switch r.Method {
	case http.MethodGet:
		s.handleGet(w, r, key)
	case http.MethodPut, http.MethodPost:
		s.handlePut(w, r, key)
	case http.MethodDelete:
		s.handleDelete(w, r, key)
	default:
		http.Error(w, `{"error":"method not allowed"}`, http.StatusMethodNotAllowed)
	}
}

func (s *HTTPServer) handlePut(w http.ResponseWriter, r *http.Request, key string) {
	r.Body = http.MaxBytesReader(w, r.Body, maxValueSize+64*1024)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			s.writeJSON(w, http.StatusRequestEntityTooLarge, KVResponse{Error: "value exceeds 1 MB limit"})
		} else {
			s.writeJSON(w, http.StatusBadRequest, KVResponse{Error: "read body failed"})
		}
		return
	}
	defer r.Body.Close()

	var req PutRequest
	if len(body) > 0 {
		if err := json.Unmarshal(body, &req); err != nil {
			// If not JSON formatted, treat entire body as raw string value
			req.Value = string(body)
		}
	}
	if len(req.Value) > maxValueSize {
		s.writeJSON(w, http.StatusRequestEntityTooLarge, KVResponse{Error: "value exceeds 1 MB limit"})
		return
	}
	if req.TTLSeconds < 0 || req.TTLSeconds > 30*24*60*60 {
		s.writeJSON(w, http.StatusBadRequest, KVResponse{Error: "ttl_seconds must be between 0 and 2592000"})
		return
	}

	// Verify we are leader
	if s.node.State() != raft.Leader {
		s.redirectOrError(w, "PUT")
		return
	}

	cmd := &Command{
		Op:        OpPut,
		Key:       key,
		Value:     req.Value,
		ClientID:  req.ClientID,
		RequestID: req.RequestID,
	}
	if req.TTLSeconds > 0 {
		cmd.ExpiresAtUnixNano = time.Now().Add(time.Duration(req.TTLSeconds) * time.Second).UnixNano()
	}

	cmdBytes, err := cmd.Encode()
	if err != nil {
		s.writeJSON(w, http.StatusInternalServerError, KVResponse{Error: "command encode error"})
		return
	}

	_, err = s.node.Propose(cmdBytes)
	if err != nil {
		if errors.Is(err, raft.ErrNotLeader) {
			s.redirectOrError(w, "PUT")
			return
		}
		s.writeJSON(w, http.StatusInternalServerError, KVResponse{Error: err.Error()})
		return
	}

	resp := KVResponse{
		Key:     key,
		Value:   req.Value,
		Success: true,
	}
	if cmd.ExpiresAtUnixNano > 0 {
		resp.LeaseExpiresAt = cmd.ExpiresAtUnixNano
	}
	s.writeJSON(w, http.StatusOK, resp)
}

func (s *HTTPServer) handleGet(w http.ResponseWriter, r *http.Request, key string) {
	// If query parameter linearizable=false or serializable=true, do local read directly
	isLocal := r.URL.Query().Get("linearizable") == "false" || r.URL.Query().Get("serializable") == "true"

	if !isLocal {
		// Linearizable Read via ReadIndex
		if s.node.State() != raft.Leader {
			s.redirectOrError(w, "GET")
			return
		}

		if err := s.node.ReadIndex(); err != nil {
			if errors.Is(err, raft.ErrNotLeader) {
				s.redirectOrError(w, "GET")
				return
			}
			s.writeJSON(w, http.StatusInternalServerError, KVResponse{Error: err.Error()})
			return
		}
	}

	val, found := s.sm.Get(key)
	if !found {
		s.writeJSON(w, http.StatusNotFound, KVResponse{
			Key:   key,
			Error: "key not found",
		})
		return
	}

	s.writeJSON(w, http.StatusOK, KVResponse{
		Key:     key,
		Value:   val,
		Success: true,
	})
}

func (s *HTTPServer) handleDelete(w http.ResponseWriter, r *http.Request, key string) {
	if s.node.State() != raft.Leader {
		s.redirectOrError(w, "DELETE")
		return
	}

	var req PutRequest
	if r.Body != nil {
		defer r.Body.Close()
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil && !errors.Is(err, io.EOF) {
			s.writeJSON(w, http.StatusBadRequest, KVResponse{Error: "invalid JSON"})
			return
		}
	}

	cmd := &Command{Op: OpDelete, Key: key, ClientID: req.ClientID, RequestID: req.RequestID}

	cmdBytes, err := cmd.Encode()
	if err != nil {
		s.writeJSON(w, http.StatusInternalServerError, KVResponse{Error: "encode error"})
		return
	}

	_, err = s.node.Propose(cmdBytes)
	if err != nil {
		if errors.Is(err, raft.ErrNotLeader) {
			s.redirectOrError(w, "DELETE")
			return
		}
		s.writeJSON(w, http.StatusInternalServerError, KVResponse{Error: err.Error()})
		return
	}

	s.writeJSON(w, http.StatusOK, KVResponse{
		Key:     key,
		Success: true,
	})
}

func (s *HTTPServer) redirectOrError(w http.ResponseWriter, op string) {
	leaderID := s.node.LeaderID()
	s.writeJSON(w, http.StatusTemporaryRedirect, KVResponse{
		Success: false,
		Error:   "not leader",
		Leader:  leaderID,
	})
}

type ClusterStatusResponse struct {
	NodeID      string            `json:"node_id"`
	State       string            `json:"state"`
	Term        uint64            `json:"term"`
	LeaderID    string            `json:"leader_id"`
	CommitIndex uint64            `json:"commit_index"`
	LastApplied uint64            `json:"last_applied"`
	Peers       map[string]string `json:"peers"`
	KeysCount   int               `json:"keys_count"`
}

// ConfigListResponse exposes a prefix range for configuration dashboards and
// bootstrap clients. Values are served from a leader after ReadIndex.
type ConfigListResponse struct {
	Prefix string            `json:"prefix"`
	Values map[string]string `json:"values"`
}

// FeatureFlag is stored under the reserved flags/ keyspace as JSON. Keeping it
// in the replicated KV store ensures flag changes have the same consistency
// guarantees as ordinary configuration.
type FeatureFlag struct {
	Key               string `json:"key"`
	Enabled           bool   `json:"enabled"`
	RolloutPercentage int    `json:"rollout_percentage"`
	Description       string `json:"description,omitempty"`
}

func (s *HTTPServer) requireLeaderRead(w http.ResponseWriter) bool {
	if s.node.State() != raft.Leader {
		s.redirectOrError(w, "GET")
		return false
	}
	if err := s.node.ReadIndex(); err != nil {
		if errors.Is(err, raft.ErrNotLeader) {
			s.redirectOrError(w, "GET")
		} else {
			s.writeJSON(w, http.StatusInternalServerError, KVResponse{Error: err.Error()})
		}
		return false
	}
	return true
}

// handleConfig provides a linearizable prefix range at GET /config?prefix=.
func (s *HTTPServer) handleConfig(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		s.writeJSON(w, http.StatusMethodNotAllowed, KVResponse{Error: "method not allowed"})
		return
	}
	if !s.requireLeaderRead(w) {
		return
	}
	prefix := r.URL.Query().Get("prefix")
	if len(prefix) > maxKeySize {
		s.writeJSON(w, http.StatusRequestEntityTooLarge, KVResponse{Error: "prefix exceeds 1 KB limit"})
		return
	}
	values := make(map[string]string)
	for key, value := range s.sm.GetAll() {
		if strings.HasPrefix(key, prefix) {
			values[key] = value
		}
	}
	s.writeJSON(w, http.StatusOK, ConfigListResponse{Prefix: prefix, Values: values})
}

// handleWatch streams committed changes using Server-Sent Events. Reconnect to
// the elected leader after a failover and re-list the prefix to cover any
// events missed while disconnected.
func (s *HTTPServer) handleWatch(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		s.writeJSON(w, http.StatusMethodNotAllowed, KVResponse{Error: "method not allowed"})
		return
	}
	if !s.requireLeaderRead(w) {
		return
	}
	prefix := r.URL.Query().Get("prefix")
	if len(prefix) > maxKeySize {
		s.writeJSON(w, http.StatusRequestEntityTooLarge, KVResponse{Error: "prefix exceeds 1 KB limit"})
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		s.writeJSON(w, http.StatusInternalServerError, KVResponse{Error: "streaming unsupported"})
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(": AtlasKV watch connected\n\n"))
	flusher.Flush()

	events, cancel := s.sm.Watch(prefix, 128)
	defer cancel()
	leaderCheck := time.NewTicker(100 * time.Millisecond)
	defer leaderCheck.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-leaderCheck.C:
			if s.node.State() != raft.Leader {
				return
			}
		case event, ok := <-events:
			if !ok {
				return
			}
			payload, err := json.Marshal(event)
			if err != nil {
				continue
			}
			if _, err := fmt.Fprintf(w, "event: config\ndata: %s\n\n", payload); err != nil {
				return
			}
			flusher.Flush()
		}
	}
}

func (s *HTTPServer) handleFlags(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/flags" {
		if r.Method != http.MethodGet {
			s.writeJSON(w, http.StatusMethodNotAllowed, KVResponse{Error: "method not allowed"})
			return
		}
		if !s.requireLeaderRead(w) {
			return
		}
		flags := make([]FeatureFlag, 0)
		for storedKey, value := range s.sm.GetAll() {
			if !strings.HasPrefix(storedKey, "flags/") {
				continue
			}
			var flag FeatureFlag
			if json.Unmarshal([]byte(value), &flag) == nil {
				flags = append(flags, flag)
			}
		}
		sort.Slice(flags, func(i, j int) bool { return flags[i].Key < flags[j].Key })
		s.writeJSON(w, http.StatusOK, flags)
		return
	}
	key := strings.TrimPrefix(r.URL.Path, "/flags/")
	if key == "" || len(key) > maxKeySize {
		s.writeJSON(w, http.StatusBadRequest, KVResponse{Error: "feature flag key is required and must be under 1 KB"})
		return
	}
	storageKey := "flags/" + key
	switch r.Method {
	case http.MethodGet:
		if !s.requireLeaderRead(w) {
			return
		}
		value, found := s.sm.Get(storageKey)
		if !found {
			s.writeJSON(w, http.StatusNotFound, KVResponse{Key: key, Error: "feature flag not found"})
			return
		}
		var flag FeatureFlag
		if err := json.Unmarshal([]byte(value), &flag); err != nil {
			s.writeJSON(w, http.StatusInternalServerError, KVResponse{Error: "stored feature flag is invalid"})
			return
		}
		s.writeJSON(w, http.StatusOK, flag)
	case http.MethodPut, http.MethodPatch:
		if s.node.State() != raft.Leader {
			s.redirectOrError(w, "PUT")
			return
		}
		var feature FeatureFlag
		if err := json.NewDecoder(io.LimitReader(r.Body, 64*1024)).Decode(&feature); err != nil {
			s.writeJSON(w, http.StatusBadRequest, KVResponse{Error: "invalid feature flag JSON"})
			return
		}
		if feature.RolloutPercentage < 0 || feature.RolloutPercentage > 100 {
			s.writeJSON(w, http.StatusBadRequest, KVResponse{Error: "rollout_percentage must be between 0 and 100"})
			return
		}
		feature.Key = key
		encoded, err := json.Marshal(feature)
		if err != nil {
			s.writeJSON(w, http.StatusInternalServerError, KVResponse{Error: "encode feature flag"})
			return
		}
		cmd, _ := (&Command{Op: OpPut, Key: storageKey, Value: string(encoded)}).Encode()
		if _, err := s.node.Propose(cmd); err != nil {
			if errors.Is(err, raft.ErrNotLeader) {
				s.redirectOrError(w, "PUT")
			} else {
				s.writeJSON(w, http.StatusInternalServerError, KVResponse{Error: err.Error()})
			}
			return
		}
		s.writeJSON(w, http.StatusOK, feature)
	case http.MethodDelete:
		s.handleDelete(w, r, storageKey)
	default:
		s.writeJSON(w, http.StatusMethodNotAllowed, KVResponse{Error: "method not allowed"})
	}
}

func (s *HTTPServer) handleClusterStatus(w http.ResponseWriter, r *http.Request) {
	cfg := s.node.Config()

	resp := ClusterStatusResponse{
		NodeID:      s.nodeID,
		State:       s.node.State().String(),
		Term:        s.node.Term(),
		LeaderID:    s.node.LeaderID(),
		CommitIndex: s.node.CommitIndex(),
		LastApplied: s.node.LastApplied(),
		Peers:       cfg.Servers,
		KeysCount:   len(s.sm.Keys()),
	}

	s.writeJSON(w, http.StatusOK, resp)
}

// handleMetrics exposes a compact Prometheus-compatible scrape endpoint with
// no dependency on a metrics library. Values are local-node observations.
func (s *HTTPServer) handleMetrics(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		s.writeJSON(w, http.StatusMethodNotAllowed, KVResponse{Error: "method not allowed"})
		return
	}
	state := s.node.State()
	leader := 0
	if state == raft.Leader {
		leader = 1
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	_, _ = fmt.Fprintf(w, "# HELP atlas_http_requests_total Total HTTP requests served by this node.\n")
	_, _ = fmt.Fprintf(w, "# TYPE atlas_http_requests_total counter\natlas_http_requests_total %d\n", s.requests.Load())
	_, _ = fmt.Fprintf(w, "# HELP atlas_http_requests_in_flight Current HTTP requests being served.\n")
	_, _ = fmt.Fprintf(w, "# TYPE atlas_http_requests_in_flight gauge\natlas_http_requests_in_flight %d\n", s.inFlight.Load())
	_, _ = fmt.Fprintf(w, "# HELP atlas_http_request_duration_seconds_total Cumulative HTTP request duration.\n")
	_, _ = fmt.Fprintf(w, "# TYPE atlas_http_request_duration_seconds_total counter\natlas_http_request_duration_seconds_total %.9f\n", float64(s.latencyNS.Load())/float64(time.Second))
	_, _ = fmt.Fprintf(w, "# HELP atlas_raft_term Current Raft term.\n# TYPE atlas_raft_term gauge\natlas_raft_term %d\n", s.node.Term())
	_, _ = fmt.Fprintf(w, "# HELP atlas_raft_commit_index Highest committed Raft log index.\n# TYPE atlas_raft_commit_index gauge\natlas_raft_commit_index %d\n", s.node.CommitIndex())
	_, _ = fmt.Fprintf(w, "# HELP atlas_raft_is_leader Whether this node currently believes it is leader.\n# TYPE atlas_raft_is_leader gauge\natlas_raft_is_leader %d\n", leader)
	_, _ = fmt.Fprintf(w, "# HELP atlas_kv_keys Number of keys in the local replicated state machine.\n# TYPE atlas_kv_keys gauge\natlas_kv_keys %d\n", len(s.sm.Keys()))
}

type MemberChangeRequest struct {
	NodeID  string `json:"node_id"`
	Address string `json:"address,omitempty"`
}

func (s *HTTPServer) handleAddServer(w http.ResponseWriter, r *http.Request) {
	if s.node.State() != raft.Leader {
		s.redirectOrError(w, "ADD_SERVER")
		return
	}

	var req MemberChangeRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		s.writeJSON(w, http.StatusBadRequest, KVResponse{Error: "invalid JSON"})
		return
	}

	if req.NodeID == "" || req.Address == "" {
		s.writeJSON(w, http.StatusBadRequest, KVResponse{Error: "node_id and address required"})
		return
	}

	if err := s.node.AddServer(req.NodeID, req.Address); err != nil {
		s.writeJSON(w, http.StatusInternalServerError, KVResponse{Error: err.Error()})
		return
	}

	s.writeJSON(w, http.StatusOK, KVResponse{Success: true})
}

func (s *HTTPServer) handleRemoveServer(w http.ResponseWriter, r *http.Request) {
	if s.node.State() != raft.Leader {
		s.redirectOrError(w, "REMOVE_SERVER")
		return
	}

	var req MemberChangeRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		s.writeJSON(w, http.StatusBadRequest, KVResponse{Error: "invalid JSON"})
		return
	}

	if req.NodeID == "" {
		s.writeJSON(w, http.StatusBadRequest, KVResponse{Error: "node_id required"})
		return
	}

	if err := s.node.RemoveServer(req.NodeID); err != nil {
		s.writeJSON(w, http.StatusInternalServerError, KVResponse{Error: err.Error()})
		return
	}

	s.writeJSON(w, http.StatusOK, KVResponse{Success: true})
}

func (s *HTTPServer) handleHealthz(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("OK\n"))
}

func (s *HTTPServer) writeJSON(w http.ResponseWriter, code int, val interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(val)
}
