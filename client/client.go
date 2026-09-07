// Package client provides the official Go Client SDK for AtlasKV.
package client

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Client is the thread-safe AtlasKV client.
type Client struct {
	mu         sync.RWMutex
	endpoints  []string // List of HTTP endpoints (e.g. "http://localhost:8001")
	leaderIdx  int      // Index of endpoint currently assumed to be leader
	clientID   string   // Globally unique ID for this client instance
	requestSeq uint64   // Atomic counter for request IDs
	httpClient *http.Client
	maxRetries int
	retryDelay time.Duration
}

// Config configures the AtlasKV client.
type Config struct {
	Endpoints  []string
	Timeout    time.Duration
	MaxRetries int
	RetryDelay time.Duration
}

// New creates a new AtlasKV client instance.
func New(cfg Config) *Client {
	if cfg.Timeout == 0 {
		cfg.Timeout = 3 * time.Second
	}
	if cfg.MaxRetries == 0 {
		cfg.MaxRetries = 5
	}
	if cfg.RetryDelay == 0 {
		cfg.RetryDelay = 100 * time.Millisecond
	}

	formattedEndpoints := make([]string, len(cfg.Endpoints))
	for i, ep := range cfg.Endpoints {
		if !strings.HasPrefix(ep, "http://") && !strings.HasPrefix(ep, "https://") {
			formattedEndpoints[i] = "http://" + ep
		} else {
			formattedEndpoints[i] = ep
		}
	}

	return &Client{
		endpoints:  formattedEndpoints,
		leaderIdx:  0,
		clientID:   generateUUID(),
		httpClient: &http.Client{Timeout: cfg.Timeout},
		maxRetries: cfg.MaxRetries,
		retryDelay: cfg.RetryDelay,
	}
}

// Put sets key to value in the replicated store.
func (c *Client) Put(key, value string) error {
	return c.PutWithTTL(key, value, 0)
}

// PutWithTTL stores a key with an optional leader-assigned lease. A zero TTL
// creates a durable key; a positive TTL is replicated and later removed by a
// committed EXPIRE entry.
func (c *Client) PutWithTTL(key, value string, ttl time.Duration) error {
	if ttl < 0 {
		return errors.New("ttl cannot be negative")
	}
	reqID := atomic.AddUint64(&c.requestSeq, 1)

	payload := map[string]interface{}{
		"value":      value,
		"client_id":  c.clientID,
		"request_id": reqID,
	}
	if ttl > 0 {
		seconds := int64(ttl / time.Second)
		if seconds < 1 {
			seconds = 1
		}
		payload["ttl_seconds"] = seconds
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}

	return c.executeWithRetry(http.MethodPut, "/kv/"+url.PathEscape(key), body, nil)
}

// Get retrieves the value associated with key.
func (c *Client) Get(key string) (string, error) {
	var resp struct {
		Value   string `json:"value"`
		Success bool   `json:"success"`
		Error   string `json:"error"`
	}

	err := c.executeWithRetry(http.MethodGet, "/kv/"+url.PathEscape(key), nil, &resp)
	if err != nil {
		return "", err
	}

	if resp.Error != "" {
		return "", errors.New(resp.Error)
	}

	return resp.Value, nil
}

// Delete removes key from the replicated store.
func (c *Client) Delete(key string) error {
	reqID := atomic.AddUint64(&c.requestSeq, 1)
	body, err := json.Marshal(map[string]interface{}{
		"client_id":  c.clientID,
		"request_id": reqID,
	})
	if err != nil {
		return err
	}
	return c.executeWithRetry(http.MethodDelete, "/kv/"+url.PathEscape(key), body, nil)
}

// Status retrieves cluster status from the current leader.
func (c *Client) Status() (map[string]interface{}, error) {
	var status map[string]interface{}
	err := c.executeWithRetry(http.MethodGet, "/cluster/status", nil, &status)
	return status, err
}

func (c *Client) executeWithRetry(method, path string, bodyBytes []byte, out interface{}) error {
	if len(c.endpoints) == 0 {
		return errors.New("at least one AtlasKV endpoint is required")
	}
	retries := 0

	for retries < c.maxRetries {
		endpoint := c.currentEndpoint()
		url := endpoint + path

		var bodyReader io.Reader
		if bodyBytes != nil {
			bodyReader = bytes.NewReader(bodyBytes)
		}

		req, err := http.NewRequest(method, url, bodyReader)
		if err != nil {
			return err
		}
		if bodyBytes != nil {
			req.Header.Set("Content-Type", "application/json")
		}

		resp, err := c.httpClient.Do(req)
		if err != nil {
			// Network error, try next endpoint
			c.nextEndpoint()
			retries++
			time.Sleep(c.retryDelay)
			continue
		}

		respBody, _ := io.ReadAll(resp.Body)
		resp.Body.Close()

		if resp.StatusCode == http.StatusOK {
			if out != nil && len(respBody) > 0 {
				if err := json.Unmarshal(respBody, out); err != nil {
					return fmt.Errorf("decode response: %w", err)
				}
			}
			return nil
		}

		// Handle Redirects / Not Leader response
		if resp.StatusCode == http.StatusTemporaryRedirect || resp.StatusCode == http.StatusMovedPermanently {
			c.nextEndpoint()
			retries++
			time.Sleep(c.retryDelay)
			continue
		}

		if resp.StatusCode == http.StatusNotFound {
			return fmt.Errorf("key not found")
		}

		// Other HTTP error
		var errResp struct {
			Error  string `json:"error"`
			Leader string `json:"leader"`
		}
		_ = json.Unmarshal(respBody, &errResp)

		if strings.Contains(errResp.Error, "not leader") {
			c.nextEndpoint()
			retries++
			time.Sleep(c.retryDelay)
			continue
		}

		return fmt.Errorf("HTTP %d: %s", resp.StatusCode, string(respBody))
	}

	return fmt.Errorf("exceeded max retries (%d) attempting %s %s", c.maxRetries, method, path)
}

func (c *Client) currentEndpoint() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.endpoints[c.leaderIdx%len(c.endpoints)]
}

func (c *Client) nextEndpoint() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.leaderIdx = (c.leaderIdx + 1) % len(c.endpoints)
}

func generateUUID() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
