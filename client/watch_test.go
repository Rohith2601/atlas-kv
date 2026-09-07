package client_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/rohith/atlas-kv/client"
)

func TestWatchDecodesSSEEvent(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/watch" || r.URL.Query().Get("prefix") != "payments/" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "event: config\ndata: {\"event\":\"UPDATE\",\"key\":\"payments/fraud\",\"value\":\"false\",\"revision\":9}\n\n")
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	defer server.Close()

	c := client.New(client.Config{Endpoints: []string{server.URL}})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	events, errs := c.Watch(ctx, "payments/")

	select {
	case event := <-events:
		if event.Type != "UPDATE" || event.Key != "payments/fraud" || event.Value != "false" || event.Revision != 9 {
			t.Fatalf("unexpected watch event: %+v", event)
		}
	case err := <-errs:
		t.Fatalf("watch returned error before event: %v", err)
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for watch event")
	}
}
