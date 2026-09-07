package benchmark

import (
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rohith/atlas-kv/client"
)

// BenchmarkConfig holds test execution options.
type BenchmarkConfig struct {
	Endpoints   []string
	TotalOps    int
	Concurrency int
	KeyCount    int
	ValueSize   int
	ReadRatio   float64
	DeleteRatio float64
	WarmupOps   int
}

// Result captures the benchmark run statistics.
type Result struct {
	TotalOps       int
	SuccessfulOps  uint64
	FailedOps      uint64
	Duration       time.Duration
	ThroughputOps  float64
	P50Latency     time.Duration
	P95Latency     time.Duration
	P99Latency     time.Duration
	MaxLatency     time.Duration
	MinLatency     time.Duration
	AverageLatency time.Duration
}

// Runner executes load tests against an active AtlasKV cluster.
type Runner struct {
	config BenchmarkConfig
}

// NewRunner creates a new benchmark runner.
func NewRunner(cfg BenchmarkConfig) *Runner {
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 10
	}
	if cfg.KeyCount <= 0 {
		cfg.KeyCount = 1000
	}
	if cfg.ValueSize <= 0 {
		cfg.ValueSize = 128
	}
	return &Runner{config: cfg}
}

// Run executes the configured workload across concurrent worker goroutines.
func (r *Runner) Run() (*Result, error) {
	// Warmup: populate initial keys
	if r.config.WarmupOps > 0 {
		fmt.Printf("Warming up database with %d initial PUT operations...\n", r.config.WarmupOps)
		c := client.New(client.Config{Endpoints: r.config.Endpoints})
		for i := 0; i < r.config.WarmupOps; i++ {
			_ = c.Put(fmt.Sprintf("key:%08d", i), strings.Repeat("W", r.config.ValueSize))
		}
	}

	fmt.Printf("Running Benchmark: %d ops across %d workers (Read: %.0f%%, Write: %.0f%%)...\n",
		r.config.TotalOps, r.config.Concurrency, r.config.ReadRatio*100, (1.0-r.config.ReadRatio-r.config.DeleteRatio)*100)

	opsPerWorker := r.config.TotalOps / r.config.Concurrency
	latencies := make([][]time.Duration, r.config.Concurrency)

	var successCount uint64
	var failCount uint64
	var wg sync.WaitGroup

	startTime := time.Now()

	for workerID := 0; workerID < r.config.Concurrency; workerID++ {
		wg.Add(1)
		go func(wid int) {
			defer wg.Done()

			c := client.New(client.Config{
				Endpoints:  r.config.Endpoints,
				Timeout:    5 * time.Second,
				MaxRetries: 3,
			})
			gen := NewWorkloadGenerator(r.config.KeyCount, r.config.ValueSize, r.config.ReadRatio, r.config.DeleteRatio)
			workerLatencies := make([]time.Duration, 0, opsPerWorker)

			for i := 0; i < opsPerWorker; i++ {
				op := gen.Next()
				opStart := time.Now()
				var err error

				switch op.Type {
				case OpTypeGet:
					_, err = c.Get(op.Key)
				case OpTypePut:
					err = c.Put(op.Key, op.Value)
				case OpTypeDelete:
					err = c.Delete(op.Key)
				}

				elapsed := time.Since(opStart)
				workerLatencies = append(workerLatencies, elapsed)

				if err == nil || err.Error() == "key not found" {
					atomic.AddUint64(&successCount, 1)
				} else {
					atomic.AddUint64(&failCount, 1)
				}
			}

			latencies[wid] = workerLatencies
		}(workerID)
	}

	wg.Wait()
	totalDuration := time.Since(startTime)

	// Aggregate and sort all latencies
	var allLatencies []time.Duration
	var totalLatencySum time.Duration

	for _, list := range latencies {
		for _, lat := range list {
			allLatencies = append(allLatencies, lat)
			totalLatencySum += lat
		}
	}

	sort.Slice(allLatencies, func(i, j int) bool {
		return allLatencies[i] < allLatencies[j]
	})

	n := len(allLatencies)
	if n == 0 {
		return nil, fmt.Errorf("no operations recorded")
	}

	p50 := allLatencies[int(float64(n)*0.50)]
	p95 := allLatencies[int(float64(n)*0.95)]
	p99 := allLatencies[int(float64(n)*0.99)]
	minLat := allLatencies[0]
	maxLat := allLatencies[n-1]
	avgLat := totalLatencySum / time.Duration(n)

	throughput := float64(successCount+failCount) / totalDuration.Seconds()

	result := &Result{
		TotalOps:       n,
		SuccessfulOps:  successCount,
		FailedOps:      failCount,
		Duration:       totalDuration,
		ThroughputOps:  throughput,
		P50Latency:     p50,
		P95Latency:     p95,
		P99Latency:     p99,
		MinLatency:     minLat,
		MaxLatency:     maxLat,
		AverageLatency: avgLat,
	}

	return result, nil
}

// PrintResults outputs a formatted Markdown summary of the benchmark result.
func (res *Result) PrintResults() {
	fmt.Println("\n=======================================================")
	fmt.Println("             AtlasKV Benchmark Results                 ")
	fmt.Println("=======================================================")
	fmt.Printf("Total Operations:    %d\n", res.TotalOps)
	fmt.Printf("Successful Ops:      %d\n", res.SuccessfulOps)
	fmt.Printf("Failed Ops:          %d\n", res.FailedOps)
	fmt.Printf("Total Duration:      %v\n", res.Duration.Round(time.Millisecond))
	fmt.Printf("Throughput:          %.2f ops/sec\n", res.ThroughputOps)
	fmt.Println("-------------------------------------------------------")
	fmt.Printf("Latency (P50):       %v\n", res.P50Latency.Round(time.Microsecond))
	fmt.Printf("Latency (P95):       %v\n", res.P95Latency.Round(time.Microsecond))
	fmt.Printf("Latency (P99):       %v\n", res.P99Latency.Round(time.Microsecond))
	fmt.Printf("Latency (Average):   %v\n", res.AverageLatency.Round(time.Microsecond))
	fmt.Printf("Latency (Min / Max): %v / %v\n", res.MinLatency.Round(time.Microsecond), res.MaxLatency.Round(time.Microsecond))
	fmt.Println("=======================================================")
}
