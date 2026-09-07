package client

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// WatchEvent is emitted by Watch after a configuration change is committed.
type WatchEvent struct {
	Type      string `json:"event"`
	Key       string `json:"key"`
	OldValue  string `json:"old_value,omitempty"`
	Value     string `json:"value,omitempty"`
	Revision  uint64 `json:"revision"`
	ExpiresAt int64  `json:"expires_at_unix_nano,omitempty"`
}

// Watch subscribes to committed changes for keys with prefix. It reconnects
// after a leader redirect, stream close, or transient network error. Consumers
// should re-list their prefix after reconnecting if they require gap recovery.
func (c *Client) Watch(ctx context.Context, prefix string) (<-chan WatchEvent, <-chan error) {
	events := make(chan WatchEvent, 128)
	errs := make(chan error, 1)

	go func() {
		defer close(events)
		defer close(errs)
		if len(c.endpoints) == 0 {
			errs <- fmt.Errorf("at least one AtlasKV endpoint is required")
			return
		}

		watchHTTP := *c.httpClient
		watchHTTP.Timeout = 0
		for {
			if ctx.Err() != nil {
				return
			}
			endpoint := c.currentEndpoint()
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/watch?prefix="+url.QueryEscape(prefix), nil)
			if err != nil {
				sendWatchError(errs, err)
				return
			}
			resp, err := watchHTTP.Do(req)
			if err == nil && resp.StatusCode == http.StatusOK {
				err = consumeWatchStream(ctx, resp, events)
			} else if err == nil {
				resp.Body.Close()
				err = fmt.Errorf("watch request returned HTTP %d", resp.StatusCode)
			}

			if ctx.Err() != nil {
				return
			}
			if err != nil {
				sendWatchError(errs, err)
			}
			c.nextEndpoint()
			select {
			case <-ctx.Done():
				return
			case <-time.After(c.retryDelay):
			}
		}
	}()
	return events, errs
}

func consumeWatchStream(ctx context.Context, resp *http.Response, events chan<- WatchEvent) error {
	defer resp.Body.Close()
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 1024), 1024*1024)
	for scanner.Scan() {
		line := scanner.Text()
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		var event WatchEvent
		if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &event); err != nil {
			return fmt.Errorf("decode watch event: %w", err)
		}
		select {
		case events <- event:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return scanner.Err()
}

func sendWatchError(errs chan<- error, err error) {
	select {
	case errs <- err:
	default:
	}
}
