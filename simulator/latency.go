package simulator

import (
	"math/rand"
	"sync"
	"time"
)

// NetworkFaultConfig configures simulated network degradations.
type NetworkFaultConfig struct {
	mu            sync.RWMutex
	BaseLatency   time.Duration // Fixed added latency per RPC
	Jitter        time.Duration // Randomized jitter duration
	ReorderWindow time.Duration // Extra randomized delay used to reorder delivery
	DropRate      float64       // Probability [0.0 - 1.0] of dropping a packet
	DuplicateRate float64       // Probability [0.0 - 1.0] of duplicating a packet
}

// NewNetworkFaultConfig creates default empty fault parameters.
func NewNetworkFaultConfig() *NetworkFaultConfig {
	return &NetworkFaultConfig{}
}

// SetLatency sets base latency and random jitter.
func (nfc *NetworkFaultConfig) SetLatency(base, jitter time.Duration) {
	nfc.mu.Lock()
	defer nfc.mu.Unlock()
	nfc.BaseLatency = base
	nfc.Jitter = jitter
}

// SetReorderWindow introduces a per-message randomized delay. Concurrent RPCs
// can then arrive in a different order from the order in which they were sent.
func (nfc *NetworkFaultConfig) SetReorderWindow(window time.Duration) {
	nfc.mu.Lock()
	defer nfc.mu.Unlock()
	nfc.ReorderWindow = window
}

// SetDropRate sets the probability of dropped packets.
func (nfc *NetworkFaultConfig) SetDropRate(rate float64) {
	nfc.mu.Lock()
	defer nfc.mu.Unlock()
	nfc.DropRate = rate
}

// SetDuplicateRate sets the probability of duplicated packets.
func (nfc *NetworkFaultConfig) SetDuplicateRate(rate float64) {
	nfc.mu.Lock()
	defer nfc.mu.Unlock()
	nfc.DuplicateRate = rate
}

// Reset clears all network faults.
func (nfc *NetworkFaultConfig) Reset() {
	nfc.mu.Lock()
	defer nfc.mu.Unlock()
	nfc.BaseLatency = 0
	nfc.Jitter = 0
	nfc.ReorderWindow = 0
	nfc.DropRate = 0
	nfc.DuplicateRate = 0
}

// ShouldDrop returns true if a simulated message drop should happen.
func (nfc *NetworkFaultConfig) ShouldDrop() bool {
	nfc.mu.RLock()
	defer nfc.mu.RUnlock()
	if nfc.DropRate <= 0 {
		return false
	}
	return rand.Float64() < nfc.DropRate
}

// ShouldDuplicate returns true if a simulated message should be duplicated.
func (nfc *NetworkFaultConfig) ShouldDuplicate() bool {
	nfc.mu.RLock()
	defer nfc.mu.RUnlock()
	if nfc.DuplicateRate <= 0 {
		return false
	}
	return rand.Float64() < nfc.DuplicateRate
}

// Delay blocks for the configured base latency plus randomized jitter.
func (nfc *NetworkFaultConfig) Delay() {
	nfc.mu.RLock()
	base := nfc.BaseLatency
	jitter := nfc.Jitter
	reorderWindow := nfc.ReorderWindow
	nfc.mu.RUnlock()

	if base <= 0 && jitter <= 0 && reorderWindow <= 0 {
		return
	}

	d := base
	if jitter > 0 {
		d += time.Duration(rand.Int63n(int64(jitter)))
	}
	if reorderWindow > 0 {
		d += time.Duration(rand.Int63n(int64(reorderWindow)))
	}
	time.Sleep(d)
}
