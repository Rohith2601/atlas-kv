// Package benchmark provides workload generation and performance evaluation tools.
package benchmark

import (
	"fmt"
	"math/rand"
)

// WorkloadType defines the operation mix.
type WorkloadType string

const (
	WorkloadReadHeavy  WorkloadType = "90GET_10PUT"
	WorkloadBalanced   WorkloadType = "50GET_50PUT"
	WorkloadWriteHeavy WorkloadType = "100PUT"
)

// OpType indicates single operation in workload.
type OpType int

const (
	OpTypeGet OpType = iota
	OpTypePut
	OpTypeDelete
)

// WorkloadOp represents an individual benchmark operation.
type WorkloadOp struct {
	Type  OpType
	Key   string
	Value string
}

// WorkloadGenerator produces synthetic database operations.
type WorkloadGenerator struct {
	KeyCount     int
	ValueSize    int
	ReadRatio    float64 // 0.0 to 1.0
	DeleteRatio  float64 // 0.0 to 1.0
	keys         []string
	valuePayload string
}

// NewWorkloadGenerator creates a generator with precomputed keys and payload.
func NewWorkloadGenerator(keyCount, valueSize int, readRatio, deleteRatio float64) *WorkloadGenerator {
	keys := make([]string, keyCount)
	for i := 0; i < keyCount; i++ {
		keys[i] = fmt.Sprintf("key:%08d", i)
	}

	payload := make([]byte, valueSize)
	for i := range payload {
		payload[i] = byte('A' + (i % 26))
	}

	return &WorkloadGenerator{
		KeyCount:     keyCount,
		ValueSize:    valueSize,
		ReadRatio:    readRatio,
		DeleteRatio:  deleteRatio,
		keys:         keys,
		valuePayload: string(payload),
	}
}

// Next generates the next operation according to the specified distribution.
func (wg *WorkloadGenerator) Next() WorkloadOp {
	r := rand.Float64()
	key := wg.keys[rand.Intn(wg.KeyCount)]

	if r < wg.ReadRatio {
		return WorkloadOp{
			Type: OpTypeGet,
			Key:  key,
		}
	} else if r < wg.ReadRatio+wg.DeleteRatio {
		return WorkloadOp{
			Type: OpTypeDelete,
			Key:  key,
		}
	} else {
		return WorkloadOp{
			Type:  OpTypePut,
			Key:   key,
			Value: wg.valuePayload,
		}
	}
}
