package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"math/rand"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type qtmpl struct {
	kind string // instant | range | labels | label_values | series | metadata | cardinality
	q    string // may contain %G (group) placeholder
}

var templates = []qtmpl{
	{"instant", `sum(rate(soak_requests_total[5m]))`},
	{"instant", `sum by (job) (rate(soak_requests_total[5m]))`},
	{"instant", `topk(5, soak_temperature)`},
	{"instant", `bottomk(3, soak_temperature{job="job-2"})`},
	{"instant", `count(soak_temperature)`},
	{"instant", `avg_over_time(soak_temperature{job="job-3"}[10m])`},
	{"instant", `histogram_quantile(0.9, sum by (job) (rate(soak_latency_seconds[5m])))`},
	{"instant", `histogram_count(sum(rate(soak_latency_seconds[5m])))`},
	{"instant", `histogram_sum(sum by (job) (increase(soak_latency_seconds[10m])))`},
	{"instant", `sum by (instance) (increase(soak_requests_total{instance=~"inst-1.?"}[15m]))`},
	{"instant", `max_over_time(soak_temperature{group="%G"}[1h])`},
	{"instant", `count_over_time(soak_requests_total{job="job-1"}[30m])`},
	{"instant", `quantile_over_time(0.5, soak_temperature{instance="inst-7"}[30m])`},
	{"instant", `sort_desc(sum by (job) (soak_temperature))`},
	{"instant", `stddev by (job) (soak_temperature)`},
	{"instant", `rate(soak_latency_seconds{group="%G"}[5m])`},
	{"instant", `soak_temperature{group="%G", job="job-1"}`},
	{"instant", `soak_latency_seconds{group="%G"}[2m]`},
	{"instant", `deriv(soak_temperature{group="%G"}[10m])`},
	{"instant", `sum(soak_requests_total) - sum(soak_requests_total offset 1h)`},
	{"instant", `histogram_fraction(0, 0.5, sum(rate(soak_latency_seconds[5m])))`},
	{"range", `sum(rate(soak_requests_total[5m]))`},
	{"range", `sum by (job) (rate(soak_requests_total[5m]))`},
	{"range", `topk(3, soak_temperature{job="job-4"})`},
	{"range", `avg by (job) (soak_temperature)`},
	{"range", `histogram_quantile(0.99, sum(rate(soak_latency_seconds[5m])))`},
	{"range", `histogram_avg(sum by (job) (rate(soak_latency_seconds[5m])))`},
	{"range", `sum by (job) (increase(soak_requests_total{group="%G"}[10m]))`},
	{"range", `max by (instance) (soak_temperature{group="%G"})`},
	{"range", `count(soak_requests_total)`},
	{"range", `rate(soak_latency_seconds{group="%G", job="job-0"}[5m])`},
	{"range", `soak_temperature{group="%G", job="job-5"}`},
	{"range", `max_over_time(soak_temperature{group="%G"}[15m])`},
	{"labels", ""},
	{"label_values", "job"},
	{"label_values", "group"},
	{"series", `soak_temperature{group="%G"}`},
	{"series", `soak_latency_seconds{group="%G"}`},
	{"metadata", ""},
	{"cardinality", ""},
}

type qresult struct {
	status int
	body   []byte
	err    error
	dur    time.Duration
}

func doGet(client *http.Client, base, path string, params url.Values, tenant string) qresult {
	req, _ := http.NewRequest("GET", base+path+"?"+params.Encode(), nil)
	req.Header.Set("X-Scope-OrgID", tenant)
	start := time.Now()
	resp, err := client.Do(req)
	if err != nil {
		return qresult{err: err, dur: time.Since(start)}
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	return qresult{status: resp.StatusCode, body: b, err: err, dur: time.Since(start)}
}

func runQuery(args []string) {
	fs := flag.NewFlagSet("query", flag.ExitOnError)
	tee := fs.String("tee", "", "query-tee base URL (no /prometheus suffix)")
	rustURL := fs.String("rust", "", "rust frontend base URL incl. /prometheus")
	goURL := fs.String("go", "", "go frontend base URL incl. /prometheus")
	statePath := fs.String("state", "out/write/state.json", "writer state file")
	qps := fs.Float64("qps", 2.0, "query rate")
	dur := fs.Duration("duration", 12*time.Hour, "duration")
	out := fs.String("out", "out/query", "output dir")
	listen := fs.String("listen", ":9107", "metrics listen addr")
	seed := fs.Int64("seed", 1, "rng seed")
	_ = fs.Parse(args)
	if err := os.MkdirAll(*out, 0o755); err != nil {
		log.Fatal(err)
	}
	var st runState
	for {
		s, err := readState(*statePath)
		if err == nil {
			st = s
			break
		}
		time.Sleep(time.Second)
	}
	dataStart := st.NStart * tickMs
	ctr := newCounters()
	ctr.serve(*listen)
	lat := newLatRec()
	client := &http.Client{Timeout: 120 * time.Second}
	diffF, err := os.Create(filepath.Join(*out, "diffs.jsonl"))
	if err != nil {
		log.Fatal(err)
	}
	var diffMu sync.Mutex
	var diffCount atomic.Int64
	logDiff := func(rec map[string]any) {
		if diffCount.Add(1) > 3000 {
			return
		}
		b, _ := json.Marshal(rec)
		diffMu.Lock()
		diffF.Write(append(b, '\n'))
		diffMu.Unlock()
	}

	rng := rand.New(rand.NewSource(*seed))
	var rngMu sync.Mutex
	sem := make(chan struct{}, 24)
	var wg sync.WaitGroup
	end := time.Now().Add(*dur)
	tick := time.NewTicker(time.Duration(float64(time.Second) / *qps))
	defer tick.Stop()
	var seq atomic.Uint64
	lastSum := time.Now()

	one := func(tenant string, tm qtmpl, group string, via string, r float64) {
		defer wg.Done()
		defer func() { <-sem }()
		nowMs := time.Now().UnixMilli()
		evalMs := (nowMs - 120000) / tickMs * tickMs
		if evalMs < dataStart+5*60000 {
			return
		}
		q := strings.ReplaceAll(tm.q, "%G", group)
		params := url.Values{}
		var path string
		sec := func(ms int64) string { return strconv.FormatFloat(float64(ms)/1000, 'f', 3, 64) }
		switch tm.kind {
		case "instant":
			path = "/api/v1/query"
			params.Set("query", q)
			params.Set("time", sec(evalMs))
		case "range":
			path = "/api/v1/query_range"
			avail := evalMs - dataStart
			durs := []int64{30, 60, 180, 360, 720}
			var choices []int64
			for _, m := range durs {
				if m*60000 <= avail {
					choices = append(choices, m*60000)
				}
			}
			d := int64(15 * 60000)
			if len(choices) > 0 {
				d = choices[int(r*float64(len(choices)))%len(choices)]
			}
			step := int64(math.Ceil(float64(d)/250/15000)) * 15000
			if step < 15000 {
				step = 15000
			}
			endMs := evalMs / step * step
			params.Set("query", q)
			params.Set("start", sec(endMs-d))
			params.Set("end", sec(endMs))
			params.Set("step", strconv.FormatInt(step/1000, 10))
		case "labels":
			path = "/api/v1/labels"
			params.Set("start", sec(evalMs-3600000))
			params.Set("end", sec(evalMs))
		case "label_values":
			path = "/api/v1/label/" + tm.q + "/values"
			params.Set("start", sec(evalMs-3600000))
			params.Set("end", sec(evalMs))
		case "series":
			path = "/api/v1/series"
			params.Set("match[]", q)
			params.Set("start", sec(evalMs-3600000))
			params.Set("end", sec(evalMs))
		case "metadata":
			path = "/api/v1/metadata"
		case "cardinality":
			path = "/api/v1/cardinality/label_names"
		}
		label := tm.kind
		if via == "tee" {
			res := doGet(client, *tee, path, params, tenant)
			lat.add("tee/"+label, res.dur)
			if res.err != nil || res.status != 200 {
				ctr.inc(fmt.Sprintf("soak_query_total{via=\"tee\",kind=%q,result=\"error\"}", label), 1)
				logDiff(map[string]any{"type": "tee_error", "tenant": tenant, "path": path, "params": params.Encode(), "status": res.status, "err": errStr(res.err), "body": trunc(res.body)})
				return
			}
			ctr.inc(fmt.Sprintf("soak_query_total{via=\"tee\",kind=%q,result=\"ok\"}", label), 1)
			return
		}
		var rr, gr qresult
		var w2 sync.WaitGroup
		w2.Add(2)
		go func() { defer w2.Done(); rr = doGet(client, *rustURL, path, params, tenant) }()
		go func() { defer w2.Done(); gr = doGet(client, *goURL, path, params, tenant) }()
		w2.Wait()
		lat.add("rust/"+label, rr.dur)
		lat.add("go/"+label, gr.dur)
		for _, x := range []struct {
			n string
			r qresult
		}{{"rust", rr}, {"go", gr}} {
			res := "ok"
			if x.r.err != nil || x.r.status != 200 {
				res = "error"
			}
			ctr.inc(fmt.Sprintf("soak_query_total{via=%q,kind=%q,result=%q}", x.n, label, res), 1)
		}
		verdict, detail := compareResponses(tm.kind, q, rr, gr)
		ctr.inc(fmt.Sprintf("soak_direct_compare_total{kind=%q,verdict=%q}", label, verdict), 1)
		if verdict != "match" && verdict != "both_error_match" {
			logDiff(map[string]any{"type": "direct_" + verdict, "detail": detail, "tenant": tenant, "path": path, "params": params.Encode(),
				"rust_status": rr.status, "go_status": gr.status, "rust_err": errStr(rr.err), "go_err": errStr(gr.err), "rust": trunc(rr.body), "go": trunc(gr.body)})
		}
	}

	for time.Now().Before(end) {
		<-tick.C
		rngMu.Lock()
		tenant := tenants[rng.Intn(len(tenants))]
		tm := templates[rng.Intn(len(templates))]
		group := groupOf(rng.Intn(nGroups))
		r := rng.Float64()
		rngMu.Unlock()
		via := "direct"
		if (tm.kind == "instant" || tm.kind == "range") && seq.Add(1)%2 == 0 {
			via = "tee"
		}
		select {
		case sem <- struct{}{}:
			wg.Add(1)
			go one(tenant, tm, group, via, r)
		default:
			ctr.inc("soak_query_skipped_total", 1)
		}
		if time.Since(lastSum) > 10*time.Minute {
			lastSum = time.Now()
			writeJSON(filepath.Join(*out, "summary.json"), map[string]any{"counters": ctr.snapshot(), "latency": lat.summary(), "diffs_logged": diffCount.Load()})
			log.Printf("query progress: %v", ctr.snapshot())
		}
	}
	wg.Wait()
	diffF.Close()
	writeJSON(filepath.Join(*out, "summary.json"), map[string]any{"counters": ctr.snapshot(), "latency": lat.summary(), "diffs_logged": diffCount.Load(), "final": true})
	log.Printf("query done: %v", ctr.snapshot())
}

func errStr(e error) string {
	if e == nil {
		return ""
	}
	return e.Error()
}

func trunc(b []byte) string {
	if len(b) > 16384 {
		return string(b[:16384]) + "...(truncated)"
	}
	return string(b)
}

type apiResp struct {
	Status    string          `json:"status"`
	ErrorType string          `json:"errorType"`
	Error     string          `json:"error"`
	Data      json.RawMessage `json:"data"`
	Warnings  []string        `json:"warnings"`
	Infos     []string        `json:"infos"`
}

// compareResponses returns a verdict: match, both_error_match, status_diff, error_diff,
// hard_diff, tolerance_diff, order_diff, warn_diff, parse_error.
func compareResponses(kind, q string, r, g qresult) (string, string) {
	rok := r.err == nil && r.status == 200
	gok := g.err == nil && g.status == 200
	if !rok || !gok {
		if rok != gok || r.status != g.status {
			return "status_diff", fmt.Sprintf("rust=%d/%v go=%d/%v", r.status, r.err, g.status, g.err)
		}
		var ra, ga apiResp
		_ = json.Unmarshal(r.body, &ra)
		_ = json.Unmarshal(g.body, &ga)
		if ra.ErrorType != ga.ErrorType {
			return "error_diff", ra.ErrorType + " vs " + ga.ErrorType
		}
		return "both_error_match", ""
	}
	var ra, ga apiResp
	if err := json.Unmarshal(r.body, &ra); err != nil {
		return "parse_error", "rust: " + err.Error()
	}
	if err := json.Unmarshal(g.body, &ga); err != nil {
		return "parse_error", "go: " + err.Error()
	}
	var rd, gd any
	_ = json.Unmarshal(ra.Data, &rd)
	_ = json.Unmarshal(ga.Data, &gd)
	verdict := "match"
	detail := ""
	if kind == "instant" || kind == "range" {
		rm, _ := rd.(map[string]any)
		gm, _ := gd.(map[string]any)
		if rm["resultType"] != gm["resultType"] {
			return "hard_diff", fmt.Sprintf("resultType %v vs %v", rm["resultType"], gm["resultType"])
		}
		rl, rIsList := rm["result"].([]any)
		gl, gIsList := gm["result"].([]any)
		if !rIsList || !gIsList {
			if eqJSON(rm["result"], gm["result"], false) {
				// fallthrough to warnings
			} else if eqJSON(rm["result"], gm["result"], true) {
				verdict, detail = "tolerance_diff", "scalar"
			} else {
				return "hard_diff", "scalar/string result"
			}
		} else {
			v, d := compareSeriesLists(rl, gl, strings.Contains(q, "sort"))
			if v != "match" {
				verdict, detail = v, d
			}
		}
	} else if kind == "series" || kind == "metadata" {
		// Neither endpoint guarantees an order.
		if !eqJSON(canonSort(rd), canonSort(gd), false) {
			return "hard_diff", "data differs"
		}
	} else {
		// labels and label values are sorted, cardinality is ranked by count then name.
		if !eqJSON(rd, gd, false) {
			return "hard_diff", "data differs (order kept)"
		}
	}
	if verdict == "match" {
		sort.Strings(ra.Warnings)
		sort.Strings(ga.Warnings)
		sort.Strings(ra.Infos)
		sort.Strings(ga.Infos)
		if strings.Join(ra.Warnings, "|") != strings.Join(ga.Warnings, "|") || strings.Join(ra.Infos, "|") != strings.Join(ga.Infos, "|") {
			return "warn_diff", fmt.Sprintf("warnings rust=%v go=%v infos rust=%v go=%v", ra.Warnings, ga.Warnings, ra.Infos, ga.Infos)
		}
	}
	return verdict, detail
}

func metricKey(e any) string {
	m, _ := e.(map[string]any)
	b, _ := json.Marshal(m["metric"]) // encoding/json sorts map keys
	return string(b)
}

func compareSeriesLists(rl, gl []any, ordered bool) (string, string) {
	if len(rl) != len(gl) {
		return "hard_diff", fmt.Sprintf("series count %d vs %d", len(rl), len(gl))
	}
	rmap := map[string]any{}
	for _, e := range rl {
		rmap[metricKey(e)] = e
	}
	if len(rmap) != len(rl) {
		return "hard_diff", "duplicate series in rust result"
	}
	tol := false
	for _, e := range gl {
		k := metricKey(e)
		re, ok := rmap[k]
		if !ok {
			return "hard_diff", "series only in go: " + k
		}
		if eqJSON(re, e, false) {
			continue
		}
		if eqJSON(re, e, true) {
			tol = true
			continue
		}
		return "hard_diff", "values differ for " + k
	}
	if ordered {
		for i := range rl {
			if metricKey(rl[i]) != metricKey(gl[i]) {
				return "order_diff", fmt.Sprintf("position %d", i)
			}
		}
	}
	if tol {
		return "tolerance_diff", "float tolerance"
	}
	return "match", ""
}

func eqJSON(a, b any, tol bool) bool {
	switch av := a.(type) {
	case map[string]any:
		bv, ok := b.(map[string]any)
		if !ok || len(av) != len(bv) {
			return false
		}
		for k, x := range av {
			y, ok := bv[k]
			if !ok || !eqJSON(x, y, tol) {
				return false
			}
		}
		return true
	case []any:
		bv, ok := b.([]any)
		if !ok || len(av) != len(bv) {
			return false
		}
		for i := range av {
			if !eqJSON(av[i], bv[i], tol) {
				return false
			}
		}
		return true
	case string:
		bv, ok := b.(string)
		if !ok {
			return false
		}
		if av == bv {
			return true
		}
		if !tol {
			return false
		}
		x, e1 := strconv.ParseFloat(av, 64)
		y, e2 := strconv.ParseFloat(bv, 64)
		if e1 != nil || e2 != nil {
			return false
		}
		if math.IsNaN(x) && math.IsNaN(y) {
			return true
		}
		d := math.Abs(x - y)
		return d <= 1e-12 || d <= 1e-9*math.Max(math.Abs(x), math.Abs(y))
	default:
		return a == b
	}
}

// canonSort sorts every array by its elements' JSON encoding (order-insensitive compare).
func canonSort(v any) any {
	switch x := v.(type) {
	case map[string]any:
		o := map[string]any{}
		for k, e := range x {
			o[k] = canonSort(e)
		}
		return o
	case []any:
		o := make([]any, len(x))
		for i, e := range x {
			o[i] = canonSort(e)
		}
		sort.Slice(o, func(i, j int) bool {
			a, _ := json.Marshal(o[i])
			b, _ := json.Marshal(o[j])
			return string(a) < string(b)
		})
		return o
	default:
		return v
	}
}
