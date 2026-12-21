package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

type vjob struct {
	t      int
	metric string
	kind   int
	g      int
	endMs  int64
}

type vstats struct {
	Queries        int64 `json:"queries"`
	QueryErrors    int64 `json:"query_errors"`
	Expected       int64 `json:"expected_samples"`
	OK             int64 `json:"ok"`
	Wrong          int64 `json:"wrong_value"`
	Missing        int64 `json:"missing"`
	Unexpected     int64 `json:"unexpected"`
	Uncertain      int64 `json:"uncertain_present"`
	SeriesMissing  int64 `json:"series_missing"`
	SeriesBadLabel int64 `json:"series_bad_labels"`
}

func (a *vstats) add(b vstats) {
	a.Queries += b.Queries
	a.QueryErrors += b.QueryErrors
	a.Expected += b.Expected
	a.OK += b.OK
	a.Wrong += b.Wrong
	a.Missing += b.Missing
	a.Unexpected += b.Unexpected
	a.Uncertain += b.Uncertain
	a.SeriesMissing += b.SeriesMissing
	a.SeriesBadLabel += b.SeriesBadLabel
}

type promMatrix struct {
	Status string `json:"status"`
	Error  string `json:"error"`
	Data   struct {
		ResultType string `json:"resultType"`
		Result     []struct {
			Metric     map[string]string    `json:"metric"`
			Values     [][2]json.RawMessage `json:"values"`
			Histograms [][2]json.RawMessage `json:"histograms"`
		} `json:"result"`
	} `json:"data"`
}

type promHist struct {
	Count   string   `json:"count"`
	Sum     string   `json:"sum"`
	Buckets [][4]any `json:"buckets"`
}

func runVerify(args []string) {
	fs := flag.NewFlagSet("verify", flag.ExitOnError)
	base := fs.String("url", "", "base URL incl. /prometheus")
	name := fs.String("name", "", "pass name")
	statePath := fs.String("state", "out/write/state.json", "writer state")
	failPath := fs.String("failures", "out/write/failures.jsonl", "writer failures")
	conc := fs.Int("concurrency", 8, "parallel queries")
	out := fs.String("out", "out/verify", "output dir")
	_ = fs.Parse(args)
	_ = os.MkdirAll(*out, 0o755)
	st, err := readState(*statePath)
	if err != nil {
		log.Fatal(err)
	}
	// uncertain ticks: (tenant, batch) -> set of n
	uncertain := map[[2]int]map[int64]bool{}
	if f, err := os.Open(*failPath); err == nil {
		sc := bufio.NewScanner(f)
		for sc.Scan() {
			var fl failure
			if json.Unmarshal(sc.Bytes(), &fl) == nil {
				k := [2]int{fl.Tenant, fl.Batch}
				if uncertain[k] == nil {
					uncertain[k] = map[int64]bool{}
				}
				uncertain[k][fl.N] = true
			}
		}
		f.Close()
	}
	// 1h windows, so in any run longer than query_ingesters_within (3h) + 1h some windows are
	// served by the store-gateways alone.
	const win = int64(3600 * 1000)
	t0 := st.NStart * tickMs
	tEnd := (st.NEnd - 1) * tickMs
	var ends []int64
	for w := int64(1); t0-1+(w-1)*win <= tEnd; w++ {
		ends = append(ends, t0-1+w*win)
	}
	jobs := make(chan vjob)
	var mu sync.Mutex
	var total vstats
	perTenant := map[string]*vstats{}
	for _, t := range tenants {
		perTenant[t] = &vstats{}
	}
	var badLog []string
	client := &http.Client{Timeout: 180 * time.Second}
	var wg sync.WaitGroup
	start := time.Now()
	for i := 0; i < *conc; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range jobs {
				s, bad := verifyOne(client, *base, st, uncertain, j, win)
				mu.Lock()
				total.add(s)
				perTenant[tenants[j.t]].add(s)
				if len(badLog) < 200 {
					badLog = append(badLog, bad...)
				}
				mu.Unlock()
			}
		}()
	}
	metrics := []struct {
		m string
		k int
	}{{metricReq, 0}, {metricTemp, 1}, {metricHist, 2}}
	for t := range tenants {
		for _, m := range metrics {
			for g := 0; g < nGroups; g++ {
				for _, e := range ends {
					jobs <- vjob{t, m.m, m.k, g, e}
				}
			}
		}
	}
	close(jobs)
	wg.Wait()
	res := map[string]any{"name": *name, "url": *base, "total": total, "per_tenant": perTenant, "windows": len(ends),
		"n_start": st.NStart, "n_end": st.NEnd, "elapsed_s": time.Since(start).Seconds(), "examples": badLog,
		"lost": total.Missing + total.Wrong}
	writeJSON(filepath.Join(*out, "verify-"+*name+".json"), res)
	b, _ := json.Marshal(total)
	log.Printf("verify %s: %s elapsed=%s", *name, b, time.Since(start))
}

func verifyOne(client *http.Client, base string, st runState, uncertain map[[2]int]map[int64]bool, j vjob, win int64) (vstats, []string) {
	var s vstats
	var bad []string
	nLo := max(st.NStart, (j.endMs-win)/tickMs+1)
	nHi := min(st.NEnd-1, j.endMs/tickMs)
	if nHi < nLo {
		return s, nil
	}
	// expected series
	limit := nFloatK
	if j.kind == 2 {
		limit = nHistK
	}
	expectedK := map[int]bool{}
	for k := j.g; k < limit; k += nGroups {
		expectedK[k] = true
	}
	isUnc := func(k int, n int64) bool {
		m := uncertain[[2]int{j.t, seriesPos(j.kind, k) / batchSize}]
		return m != nil && m[n]
	}
	q := fmt.Sprintf("%s{group=%q}[1h]", j.metric, groupOf(j.g))
	params := url.Values{"query": {q}, "time": {strconv.FormatFloat(float64(j.endMs)/1000, 'f', 3, 64)}}
	var pm promMatrix
	var lastErr string
	ok := false
	for attempt := 0; attempt < 4 && !ok; attempt++ {
		s.Queries++
		res := doGet(client, base, "/api/v1/query", params, tenants[j.t])
		if res.err != nil || res.status != 200 {
			s.QueryErrors++
			lastErr = fmt.Sprintf("status=%d err=%v body=%s", res.status, res.err, trunc(res.body))
			time.Sleep(time.Duration(1+attempt) * 2 * time.Second)
			continue
		}
		pm = promMatrix{}
		if err := json.Unmarshal(res.body, &pm); err != nil {
			s.QueryErrors++
			lastErr = "parse: " + err.Error()
			continue
		}
		ok = true
	}
	// count expected samples
	for k := range expectedK {
		for n := nLo; n <= nHi; n++ {
			if !isUnc(k, n) {
				s.Expected++
			}
		}
	}
	if !ok {
		s.Missing = s.Expected
		return s, []string{fmt.Sprintf("query failed %s %s t=%d: %s", tenants[j.t], q, j.endMs, lastErr)}
	}
	seen := map[int]bool{}
	for _, r := range pm.Data.Result {
		inst, e1 := strconv.Atoi(strings.TrimPrefix(r.Metric["instance"], "inst-"))
		job, e2 := strconv.Atoi(strings.TrimPrefix(r.Metric["job"], "job-"))
		k := inst*10 + job
		if e1 != nil || e2 != nil || !expectedK[k] || seen[k] || r.Metric["group"] != groupOf(k) || r.Metric["__name__"] != j.metric || len(r.Metric) != 4 {
			s.SeriesBadLabel++
			bad = append(bad, fmt.Sprintf("bad series %s %v", tenants[j.t], r.Metric))
			continue
		}
		seen[k] = true
		got := map[int64]bool{}
		check := func(tsRaw json.RawMessage) (int64, bool) {
			ts, err := strconv.ParseFloat(string(tsRaw), 64)
			if err != nil {
				return 0, false
			}
			ms := int64(math.Round(ts * 1000))
			if ms%tickMs != 0 {
				return 0, false
			}
			n := ms / tickMs
			if n < nLo || n > nHi || got[n] {
				return 0, false
			}
			got[n] = true
			return n, true
		}
		if j.kind == 2 {
			for _, p := range r.Histograms {
				n, good := check(p[0])
				if !good {
					s.Unexpected++
					continue
				}
				if isUnc(k, n) {
					s.Uncertain++
					continue
				}
				var h promHist
				if json.Unmarshal(p[1], &h) != nil || !histMatches(h, histValue(j.t, k, n)) {
					s.Wrong++
					bad = append(bad, fmt.Sprintf("wrong hist %s k=%d n=%d got=%s", tenants[j.t], k, n, string(p[1])))
					continue
				}
				s.OK++
			}
		} else {
			for _, p := range r.Values {
				n, good := check(p[0])
				if !good {
					s.Unexpected++
					continue
				}
				if isUnc(k, n) {
					s.Uncertain++
					continue
				}
				var vs string
				_ = json.Unmarshal(p[1], &vs)
				v, err := strconv.ParseFloat(vs, 64)
				var want float64
				if j.kind == 0 {
					want = reqValue(j.t, k, n)
				} else {
					want = tempValue(j.t, k, n)
				}
				if err != nil || math.Float64bits(v) != math.Float64bits(want) {
					s.Wrong++
					bad = append(bad, fmt.Sprintf("wrong value %s %s k=%d n=%d got=%s want=%v", tenants[j.t], j.metric, k, n, vs, want))
					continue
				}
				s.OK++
			}
		}
	}
	for k := range expectedK {
		if !seen[k] {
			s.SeriesMissing++
		}
	}
	s.Missing = s.Expected - s.OK - s.Wrong
	if s.Missing > 0 && len(bad) < 5 {
		bad = append(bad, fmt.Sprintf("missing %d samples %s %s t=%d", s.Missing, tenants[j.t], q, j.endMs))
	}
	return s, bad
}

func histMatches(h promHist, want histVal) bool {
	pf := func(s string) float64 {
		v, err := strconv.ParseFloat(s, 64)
		if err != nil {
			return math.NaN()
		}
		return v
	}
	if pf(h.Count) != float64(want.count) || pf(h.Sum) != want.sum {
		return false
	}
	type b struct {
		bt     float64
		lo, hi float64
		c      float64
	}
	exp := []b{{3, -0.001, 0.001, float64(want.zero)}}
	lo := 0.125
	for i := 0; i < 5; i++ {
		exp = append(exp, b{0, lo, lo * 2, float64(want.buckets[i])})
		lo *= 2
	}
	if len(h.Buckets) != len(exp) {
		return false
	}
	for i, e := range exp {
		bt, _ := h.Buckets[i][0].(float64)
		ls, _ := h.Buckets[i][1].(string)
		hs, _ := h.Buckets[i][2].(string)
		cs, _ := h.Buckets[i][3].(string)
		if bt != e.bt || pf(ls) != e.lo || pf(hs) != e.hi || pf(cs) != e.c {
			return false
		}
	}
	return true
}
