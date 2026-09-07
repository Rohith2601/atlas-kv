package kv

import (
	"strings"
	"sync"
)

// EventType describes a committed change to the replicated state machine.
type EventType string

const (
	EventPut    EventType = "PUT"
	EventUpdate EventType = "UPDATE"
	EventDelete EventType = "DELETE"
	EventExpire EventType = "EXPIRE"
)

// WatchEvent is delivered only after the corresponding Raft entry has been
// committed and applied. Revision is the Raft log index of that entry.
type WatchEvent struct {
	Type      EventType `json:"event"`
	Key       string    `json:"key"`
	OldValue  string    `json:"old_value,omitempty"`
	Value     string    `json:"value,omitempty"`
	Revision  uint64    `json:"revision"`
	ExpiresAt int64     `json:"expires_at_unix_nano,omitempty"`
}

type watcher struct {
	prefix string
	ch     chan WatchEvent
}

// Watch subscribes to future committed mutations whose keys start with prefix.
// Delivery is non-blocking. If a subscriber cannot keep up, its stream is
// closed so it can reconnect and re-list its prefix instead of silently
// missing configuration changes.
func (sm *StateMachine) Watch(prefix string, buffer int) (<-chan WatchEvent, func()) {
	if buffer < 1 {
		buffer = 1
	}

	sm.watchMu.Lock()
	id := sm.nextWatchID
	sm.nextWatchID++
	w := &watcher{prefix: prefix, ch: make(chan WatchEvent, buffer)}
	sm.watchers[id] = w
	sm.watchMu.Unlock()

	var once sync.Once
	cancel := func() {
		once.Do(func() {
			sm.watchMu.Lock()
			if watcher, ok := sm.watchers[id]; ok {
				delete(sm.watchers, id)
				close(watcher.ch)
			}
			sm.watchMu.Unlock()
		})
	}
	return w.ch, cancel
}

func (sm *StateMachine) publish(event WatchEvent) {
	sm.watchMu.Lock()
	defer sm.watchMu.Unlock()
	for id, w := range sm.watchers {
		if strings.HasPrefix(event.Key, w.prefix) {
			select {
			case w.ch <- event:
			default:
				// A watcher must not delay application of Raft entries. Closing the
				// stream makes the overflow visible to the caller.
				delete(sm.watchers, id)
				close(w.ch)
			}
		}
	}
}

func (sm *StateMachine) closeWatchers() {
	sm.watchMu.Lock()
	defer sm.watchMu.Unlock()
	for id, watcher := range sm.watchers {
		delete(sm.watchers, id)
		close(watcher.ch)
	}
}
