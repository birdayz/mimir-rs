package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/golang/snappy"
)

const batchSize = 1950

type seriesDef struct {
	kind int // 0 req, 1 temp, 2 hist
	k    int
	lbls []byte
}

// seriesList returns the per-tenant series in batch order. Position p maps to batch p/batchSize.
func seriesList() []seriesDef {
	out := make([]seriesDef, 0, 2*nFloatK+nHistK)
	for k := 0; k < nFloatK; k++ {
		out = append(out, seriesDef{0, k, encodeLabels(metricReq, k)})
		out = append(out, seriesDef{1, k, encodeLabels(metricTemp, k)})
	}
	for k := 0; k < nHistK; k++ {
		out = append(out, seriesDef{2, k, encodeLabels(metricHist, k)})
	}
	return out
}

func seriesPos(kind, k int) int {
	switch kind {
	case 0:
		return 2 * k
	case 1:
		return 2*k + 1
	default:
		return 2*nFloatK + k
	}
}

type failure struct {
	Tenant int    `json:"tenant"`
	Batch  int    `json:"batch"`
	N      int64  `json:"n"`
	Status int    `json:"status"`
	Err    string `json:"err"`
}

func runWrite(args []string) {
	fs := flag.NewFlagSet("write", flag.ExitOnError)
	targets := fs.String("targets", "", "comma-separated distributor base URLs (round-robin)")
	dur := fs.Duration("duration", 12*time.Hour, "write duration")
	out := fs.String("out", "out/write", "output dir")
	conc := fs.Int("concurrency", 8, "max in-flight push requests")
	listen := fs.String("listen", ":9106", "metrics listen addr")
	_ = fs.Parse(args)

	urls := strings.Split(*targets, ",")
	if err := os.MkdirAll(*out, 0o755); err != nil {
		log.Fatal(err)
	}
	ctr := newCounters()
	ctr.serve(*listen)
	lat := newLatRec()

	series := seriesList()
	nBatches := (len(series) + batchSize - 1) / batchSize

	now := time.Now().UnixMilli()
	nStart := now/tickMs + 2
	nEnd := nStart + int64(*dur/time.Duration(tickMs)/time.Millisecond)
	st := runState{NStart: nStart, NEnd: nEnd, Tenants: tenants, SeriesPerTen: len(series), BatchSize: batchSize}
	statePath := filepath.Join(*out, "state.json")
	writeJSON(statePath, st)
	log.Printf("write: n_start=%d n_end=%d series/tenant=%d batches/tenant=%d targets=%v", nStart, nEnd, len(series), nBatches, urls)

	ff, err := os.Create(filepath.Join(*out, "failures.jsonl"))
	if err != nil {
		log.Fatal(err)
	}
	var ffMu sync.Mutex
	client := &http.Client{Timeout: 10 * time.Second}
	sem := make(chan struct{}, *conc)
	var rr atomic.Uint64
	var wg sync.WaitGroup

	push := func(t, b int, n int64) {
		defer wg.Done()
		defer func() { <-sem }()
		ts := n * tickMs
		var raw []byte
		lo, hi := b*batchSize, min((b+1)*batchSize, len(series))
		nFloat, nHist := 0, 0
		for _, s := range series[lo:hi] {
			switch s.kind {
			case 0:
				raw = encodeFloatTS(raw, s.lbls, reqValue(t, s.k, n), ts)
				nFloat++
			case 1:
				raw = encodeFloatTS(raw, s.lbls, tempValue(t, s.k, n), ts)
				nFloat++
			default:
				raw = encodeHistTS(raw, s.lbls, histValue(t, s.k, n), ts)
				nHist++
			}
		}
		if b == 0 {
			raw = encodeMetadata(raw)
		}
		body := snappy.Encode(nil, raw)
		deadline := time.UnixMilli(ts).Add(13 * time.Second)
		var status int
		var lastErr string
		start := time.Now()
		// Every attempt for tick n must finish before tick n+1 (ts+15s) is sent for the same
		// series, or a late retry could land after it and be rejected as out of order.
		ctx, cancel := context.WithDeadline(context.Background(), deadline)
		defer cancel()
		for attempt := 0; ; attempt++ {
			u := urls[rr.Add(1)%uint64(len(urls))]
			req, _ := http.NewRequestWithContext(ctx, "POST", u+"/api/v1/push", bytes.NewReader(body))
			req.Header.Set("Content-Encoding", "snappy")
			req.Header.Set("Content-Type", "application/x-protobuf")
			req.Header.Set("X-Prometheus-Remote-Write-Version", "0.1.0")
			req.Header.Set("X-Scope-OrgID", tenants[t])
			resp, err := client.Do(req)
			if err != nil {
				status, lastErr = 0, err.Error()
			} else {
				msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
				resp.Body.Close()
				status = resp.StatusCode
				lastErr = strings.TrimSpace(string(msg))
			}
			ctr.inc(fmt.Sprintf("soak_write_attempts_total{status=\"%d\"}", status), 1)
			if status/100 == 2 {
				break
			}
			retryable := status == 0 || status == 429 || status >= 500
			backoff := time.Duration(250<<attempt) * time.Millisecond
			if !retryable || attempt >= 4 || time.Now().Add(backoff).After(deadline) {
				break
			}
			ctr.inc("soak_write_retries_total", 1)
			time.Sleep(backoff)
		}
		lat.add("push", time.Since(start))
		if status/100 == 2 {
			ctr.inc("soak_write_requests_total{result=\"ok\"}", 1)
			ctr.inc("soak_write_float_samples_total", float64(nFloat))
			ctr.inc("soak_write_histogram_samples_total", float64(nHist))
			return
		}
		ctr.inc("soak_write_requests_total{result=\"failed\"}", 1)
		line, _ := json.Marshal(failure{Tenant: t, Batch: b, N: n, Status: status, Err: lastErr})
		ffMu.Lock()
		ff.Write(append(line, '\n'))
		ffMu.Unlock()
	}

	lastLog := time.Now()
	for n := nStart; n < nEnd; n++ {
		time.Sleep(time.Until(time.UnixMilli(n * tickMs)))
		for t := range tenants {
			for b := 0; b < nBatches; b++ {
				sem <- struct{}{}
				wg.Add(1)
				go push(t, b, n)
			}
		}
		ctr.inc("soak_write_ticks_total", 1)
		if time.Since(lastLog) > 5*time.Minute {
			lastLog = time.Now()
			log.Printf("write progress: tick %d/%d counters=%v", n-nStart+1, nEnd-nStart, ctr.snapshot())
			writeJSON(filepath.Join(*out, "summary.json"), map[string]any{"counters": ctr.snapshot(), "latency": lat.summary(), "state": st})
		}
	}
	wg.Wait()
	ff.Close()
	st.Final = true
	writeJSON(statePath, st)
	writeJSON(filepath.Join(*out, "summary.json"), map[string]any{"counters": ctr.snapshot(), "latency": lat.summary(), "state": st})
	log.Printf("write done: %v", ctr.snapshot())
}
