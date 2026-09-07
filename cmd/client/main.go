package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/rohith/atlas-kv/benchmark"
	"github.com/rohith/atlas-kv/client"
)

func printUsage() {
	fmt.Println(`AtlasKV CLI Client

Usage:
  atlaskv-client [flags] <command> [arguments]

Commands:
  put <key> <value>        Store or overwrite a key-value pair
  get <key>                Retrieve the value of a key
  delete <key>             Delete a key-value pair
  status                   Show current cluster state and leader info
  benchmark                Run performance load test against cluster

Flags:
  -endpoints string        Comma-separated HTTP addresses (default "localhost:8001,localhost:8002,localhost:8003")
  -timeout duration        Client timeout (default 3s)
  -retries int             Maximum retries for failed leader requests (default 5)

Benchmark Flags:
  -ops int                 Total operations to execute in benchmark (default 5000)
  -concurrency int         Concurrent client workers in benchmark (default 20)
  -read-ratio float        Fraction of operations that are GETs [0.0 - 1.0] (default 0.5)
  -val-size int            Payload size in bytes (default 128)

Examples:
  atlaskv-client put user:101 Rohith
  atlaskv-client get user:101
  atlaskv-client delete user:101
  atlaskv-client status
  atlaskv-client -ops 10000 -concurrency 50 benchmark`)
}

func main() {
	var (
		endpointsFlag   = flag.String("endpoints", "localhost:8001,localhost:8002,localhost:8003", "Comma-separated list of cluster HTTP endpoints")
		timeoutFlag     = flag.Duration("timeout", 3*time.Second, "Request timeout")
		retriesFlag     = flag.Int("retries", 5, "Maximum retries")
		opsFlag         = flag.Int("ops", 5000, "Benchmark total operations")
		concurrencyFlag = flag.Int("concurrency", 20, "Benchmark concurrency level")
		readRatioFlag   = flag.Float64("read-ratio", 0.5, "Benchmark read ratio (0.0 - 1.0)")
		valSizeFlag     = flag.Int("val-size", 128, "Benchmark value size in bytes")
	)
	flag.Parse()

	args := flag.Args()
	if len(args) < 1 {
		printUsage()
		os.Exit(1)
	}

	endpoints := strings.Split(*endpointsFlag, ",")
	for i := range endpoints {
		endpoints[i] = strings.TrimSpace(endpoints[i])
	}

	c := client.New(client.Config{
		Endpoints:  endpoints,
		Timeout:    *timeoutFlag,
		MaxRetries: *retriesFlag,
	})

	command := strings.ToLower(args[0])

	switch command {
	case "put":
		if len(args) < 3 {
			fmt.Println("Error: 'put' requires <key> and <value>")
			os.Exit(1)
		}
		key := args[1]
		val := strings.Join(args[2:], " ")
		if err := c.Put(key, val); err != nil {
			fmt.Printf("PUT failed: %v\n", err)
			os.Exit(1)
		}
		fmt.Printf("OK (PUT %s = %s)\n", key, val)

	case "get":
		if len(args) < 2 {
			fmt.Println("Error: 'get' requires <key>")
			os.Exit(1)
		}
		key := args[1]
		val, err := c.Get(key)
		if err != nil {
			fmt.Printf("GET failed: %v\n", err)
			os.Exit(1)
		}
		fmt.Printf("%s\n", val)

	case "delete", "del":
		if len(args) < 2 {
			fmt.Println("Error: 'delete' requires <key>")
			os.Exit(1)
		}
		key := args[1]
		if err := c.Delete(key); err != nil {
			fmt.Printf("DELETE failed: %v\n", err)
			os.Exit(1)
		}
		fmt.Printf("OK (DELETED %s)\n", key)

	case "status":
		status, err := c.Status()
		if err != nil {
			fmt.Printf("STATUS failed: %v\n", err)
			os.Exit(1)
		}
		formatted, _ := json.MarshalIndent(status, "", "  ")
		fmt.Println(string(formatted))

	case "benchmark", "bench":
		runner := benchmark.NewRunner(benchmark.BenchmarkConfig{
			Endpoints:   endpoints,
			TotalOps:    *opsFlag,
			Concurrency: *concurrencyFlag,
			ValueSize:   *valSizeFlag,
			ReadRatio:   *readRatioFlag,
			WarmupOps:   100,
		})
		res, err := runner.Run()
		if err != nil {
			fmt.Printf("Benchmark error: %v\n", err)
			os.Exit(1)
		}
		res.PrintResults()

	default:
		fmt.Printf("Unknown command: %s\n", command)
		printUsage()
		os.Exit(1)
	}
}
