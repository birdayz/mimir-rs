// soakctl drives the mixed Go + Rust Mimir 12h soak: deterministic remote-write load
// (write), a query driver that diffs the Go and Rust read paths (query), and a
// post-flush exact readback verifier (verify).
package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"time"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: soakctl write|query|verify [flags]")
		os.Exit(2)
	}
	switch os.Args[1] {
	case "write":
		runWrite(os.Args[2:])
	case "query":
		runQuery(os.Args[2:])
	case "verify":
		runVerify(os.Args[2:])
	default:
		fmt.Fprintln(os.Stderr, "unknown subcommand", os.Args[1])
		os.Exit(2)
	}
}

type runState struct {
	NStart       int64    `json:"n_start"`
	NEnd         int64    `json:"n_end"`
	Tenants      []string `json:"tenants"`
	SeriesPerTen int      `json:"series_per_tenant"`
	BatchSize    int      `json:"batch_size"`
	Final        bool     `json:"final"`
}

func writeJSON(path string, v any) {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		panic(err)
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		panic(err)
	}
	if err := os.Rename(tmp, path); err != nil {
		panic(err)
	}
}

func readState(path string) (runState, error) {
	var s runState
	b, err := os.ReadFile(path)
	if err != nil {
		return s, err
	}
	err = json.Unmarshal(b, &s)
	return s, err
}

// latency recorder
type latRec struct {
	mu sync.Mutex
	m  map[string][]float64
}

func newLatRec() *latRec { return &latRec{m: map[string][]float64{}} }
func (l *latRec) add(k string, d time.Duration) {
	l.mu.Lock()
	l.m[k] = append(l.m[k], d.Seconds())
	l.mu.Unlock()
}
func (l *latRec) summary() map[string]map[string]float64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := map[string]map[string]float64{}
	for k, v := range l.m {
		s := append([]float64(nil), v...)
		sort.Float64s(s)
		q := func(p float64) float64 {
			if len(s) == 0 {
				return 0
			}
			i := int(p * float64(len(s)-1))
			return s[i]
		}
		var sum float64
		for _, x := range s {
			sum += x
		}
		out[k] = map[string]float64{"n": float64(len(s)), "p50": q(0.5), "p95": q(0.95), "p99": q(0.99), "max": q(1), "mean": sum / float64(max(1, len(s)))}
	}
	return out
}

// counters exposed on /metrics
type counters struct {
	mu sync.Mutex
	m  map[string]float64
}

func newCounters() *counters { return &counters{m: map[string]float64{}} }
func (c *counters) inc(k string, v float64) {
	c.mu.Lock()
	c.m[k] += v
	c.mu.Unlock()
}
func (c *counters) snapshot() map[string]float64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	o := make(map[string]float64, len(c.m))
	for k, v := range c.m {
		o[k] = v
	}
	return o
}
func (c *counters) serve(addr string) {
	if addr == "" {
		return
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		snap := c.snapshot()
		keys := make([]string, 0, len(snap))
		for k := range snap {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		var b strings.Builder
		for _, k := range keys {
			fmt.Fprintf(&b, "%s %g\n", k, snap[k])
		}
		_, _ = w.Write([]byte(b.String()))
	})
	go func() { _ = http.ListenAndServe(addr, mux) }()
}
