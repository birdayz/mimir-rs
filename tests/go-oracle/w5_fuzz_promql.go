// SPDX-License-Identifier: AGPL-3.0-only
// Wave 5 PromQL fuzz oracle: bit-exact (NaN / StaleNaN / -0 / Inf safe) variant of prom-query.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"time"

	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"

	"github.com/grafana/mimir/pkg/streamingpromql"
)

type w5FloatIn struct {
	T    int64  `json:"t"`
	Bits uint64 `json:"bits"`
}

type w5SeriesIn struct {
	Labels     []LabelJSON     `json:"labels"`
	Floats     []w5FloatIn     `json:"floats,omitempty"`
	Histograms []HistogramJSON `json:"histograms,omitempty"`
}

type w5Request struct {
	Engine  string        `json:"engine"`
	Series  []w5SeriesIn  `json:"series"`
	Queries []w4PromQuery `json:"queries"`
}

type w5Hist struct {
	T             int64      `json:"t"`
	Schema        int32      `json:"schema"`
	ZeroThreshold uint64     `json:"zero_threshold"`
	ZeroCount     uint64     `json:"zero_count"`
	Count         uint64     `json:"count"`
	Sum           uint64     `json:"sum"`
	ResetHint     uint32     `json:"reset_hint"`
	PosSpans      []SpanJSON `json:"pos_spans,omitempty"`
	PosBuckets    []uint64   `json:"pos_buckets,omitempty"`
	NegSpans      []SpanJSON `json:"neg_spans,omitempty"`
	NegBuckets    []uint64   `json:"neg_buckets,omitempty"`
	Custom        []uint64   `json:"custom,omitempty"`
}

type w5Point struct {
	T    int64  `json:"t"`
	Bits uint64 `json:"bits"`
}

type w5Sample struct {
	Metric   map[string]string `json:"metric,omitempty"`
	T        int64             `json:"t"`
	Bits     uint64            `json:"bits"`
	H        *w5Hist           `json:"h,omitempty"`
	DropName bool              `json:"drop_name,omitempty"`
}

type w5SeriesOut struct {
	Metric   map[string]string `json:"metric,omitempty"`
	Floats   []w5Point         `json:"floats,omitempty"`
	Hists    []w5Hist          `json:"hists,omitempty"`
	DropName bool              `json:"drop_name,omitempty"`
}

type w5Result struct {
	Type     string        `json:"type"`
	Error    string        `json:"error,omitempty"`
	Warnings []string      `json:"warnings,omitempty"`
	Infos    []string      `json:"infos,omitempty"`
	Vector   []w5Sample    `json:"vector,omitempty"`
	Matrix   []w5SeriesOut `json:"matrix,omitempty"`
	Scalar   *w5Sample     `json:"scalar,omitempty"`
	String   *w5Sample     `json:"string,omitempty"`
	StrValue string        `json:"str_value,omitempty"`
}

type w5Response struct {
	Results []w5Result `json:"results"`
}

func w5FloatBits(vs []float64) []uint64 {
	if len(vs) == 0 {
		return nil
	}
	out := make([]uint64, len(vs))
	for i, v := range vs {
		out[i] = math.Float64bits(v)
	}
	return out
}

func w5Histogram(t int64, h *histogram.FloatHistogram) *w5Hist {
	if h == nil {
		return nil
	}
	return &w5Hist{
		T:             t,
		Schema:        h.Schema,
		ZeroThreshold: math.Float64bits(h.ZeroThreshold),
		ZeroCount:     math.Float64bits(h.ZeroCount),
		Count:         math.Float64bits(h.Count),
		Sum:           math.Float64bits(h.Sum),
		ResetHint:     uint32(h.CounterResetHint),
		PosSpans:      fromSpansProm(h.PositiveSpans),
		PosBuckets:    w5FloatBits(h.PositiveBuckets),
		NegSpans:      fromSpansProm(h.NegativeSpans),
		NegBuckets:    w5FloatBits(h.NegativeBuckets),
		Custom:        w5FloatBits(h.CustomValues),
	}
}

func w5BuildSeries(s w5SeriesIn) storage.Series {
	samples := make([]chunks.Sample, 0, len(s.Floats)+len(s.Histograms))
	for _, f := range s.Floats {
		samples = append(samples, sampleWithFloat{t: f.T, f: math.Float64frombits(f.Bits)})
	}
	for _, h := range s.Histograms {
		if h.IsFloat {
			samples = append(samples, sampleWithFloatHistogram{t: h.TimestampMs, fh: toPromFloatHistogram(h)})
		} else {
			ih := toPromHistogram(h)
			samples = append(samples, w5IntHistSample{t: h.TimestampMs, h: ih, fh: ih.ToFloat(nil)})
		}
	}
	sort.SliceStable(samples, func(i, j int) bool { return samples[i].T() < samples[j].T() })
	return w5ListSeries{lbls: w4LabelsFromJSON(s.Labels), samples: samples}
}

func w5BuildQueryable(in []w5SeriesIn) storage.Queryable {
	series := make([]storage.Series, 0, len(in))
	for _, s := range in {
		series = append(series, w5BuildSeries(s))
	}
	return &w5SortedQueryable{series: series}
}

// w5SortedQueryable always hands series out sorted by labels, like TSDB-backed queriers do,
// regardless of the sortSeries hint.
type w5SortedQueryable struct{ series []storage.Series }

func (q *w5SortedQueryable) Querier(_, _ int64) (storage.Querier, error) {
	return &w5SortedQuerier{w4PromQuerier{series: q.series}}, nil
}

type w5SortedQuerier struct{ w4PromQuerier }

func (q *w5SortedQuerier) Select(ctx context.Context, _ bool, hints *storage.SelectHints, matchers ...*labels.Matcher) storage.SeriesSet {
	return q.w4PromQuerier.Select(ctx, true, hints, matchers...)
}

func w5SampleFromProm(s promql.Sample) w5Sample {
	return w5Sample{Metric: w4LabelsToMap(s.Metric), T: s.T, Bits: math.Float64bits(s.F), H: w5Histogram(s.T, s.H), DropName: s.DropName}
}

func w5Convert(r w4PromQueryResult, res *promql.Result) w5Result {
	out := w5Result{Type: r.Type, Error: r.Error, Warnings: r.Warnings, Infos: r.Infos}
	if res == nil || res.Err != nil {
		return out
	}
	switch v := res.Value.(type) {
	case promql.Vector:
		for _, s := range v {
			out.Vector = append(out.Vector, w5SampleFromProm(s))
		}
	case promql.Matrix:
		for _, s := range v {
			ms := w5SeriesOut{Metric: w4LabelsToMap(s.Metric), DropName: s.DropName}
			for _, p := range s.Floats {
				ms.Floats = append(ms.Floats, w5Point{T: p.T, Bits: math.Float64bits(p.F)})
			}
			for _, p := range s.Histograms {
				ms.Hists = append(ms.Hists, *w5Histogram(p.T, p.H))
			}
			out.Matrix = append(out.Matrix, ms)
		}
	case promql.Scalar:
		out.Scalar = &w5Sample{T: v.T, Bits: math.Float64bits(v.V)}
	case promql.String:
		out.StrValue = v.V
		out.String = &w5Sample{T: v.T}
	}
	return out
}

func cmdPromQueryExact(input []byte) (*w5Response, error) {
	var req w5Request
	if err := json.Unmarshal(input, &req); err != nil {
		return nil, err
	}
	queryable := w5BuildQueryable(req.Series)
	out := &w5Response{}
	for _, q := range req.Queries {
		var (
			res  *promql.Result
			base w4PromQueryResult
		)
		switch req.Engine {
		case "prometheus":
			res, base = w5Exec(w4PrometheusEngine(q.DelayedNameRemoval), queryable, q)
		case "mimir", "mimir-flag-defaults":
			opts := streamingpromql.NewTestEngineOpts()
			// Pedantic mode is test-only: it panics when Go itself leaks memory accounting, which
			// would take every other query of the batch down with it.
			opts.Pedantic = false
			if req.Engine == "mimir-flag-defaults" {
				// Defaults of EngineOpts.RegisterFlags.
				opts.EnableNarrowBinarySelectors = false
				opts.EnablePropagateMatchers = false
			}
			engine, err := w4MimirEngineWithOpts(opts, q.DelayedNameRemoval)
			if err != nil {
				return nil, err
			}
			res, base = w5ExecRecovering(engine, queryable, q)
		default:
			return nil, fmt.Errorf("unknown engine %q", req.Engine)
		}
		out.Results = append(out.Results, w5Convert(base, res))
	}
	return out, nil
}

// w5ExecRecovering reports a panic as an error: MQE lets panics during evaluation through
// (handleEvaluationPanic), unlike Prometheus' engine.
func w5ExecRecovering(engine promql.QueryEngine, q storage.Queryable, query w4PromQuery) (res *promql.Result, out w4PromQueryResult) {
	defer func() {
		if r := recover(); r != nil {
			res, out = nil, w4PromQueryResult{Type: "error", Error: fmt.Sprintf("panic: %v", r)}
		}
	}()
	return w5Exec(engine, q, query)
}

func w5Exec(engine promql.QueryEngine, q storage.Queryable, query w4PromQuery) (*promql.Result, w4PromQueryResult) {
	return w5EngineQuery(engine, q, query)
}

func w5EngineQuery(engine promql.QueryEngine, q storage.Queryable, query w4PromQuery) (*promql.Result, w4PromQueryResult) {
	ctx := context.Background()
	var (
		res *promql.Result
		err error
		qry promql.Query
	)
	if query.Instant {
		qry, err = engine.NewInstantQuery(ctx, q, nil, query.Expr, msToTime(query.StartMs))
	} else {
		qry, err = engine.NewRangeQuery(ctx, q, nil, query.Expr, msToTime(query.StartMs), msToTime(query.EndMs), time.Duration(query.StepMs)*time.Millisecond)
	}
	if err != nil {
		return nil, w4PromQueryResult{Type: "error", Error: err.Error()}
	}
	res = qry.Exec(ctx)
	qry.Close()
	return res, w4ResultToJSON(res, query.Expr)
}

// w5IntHistSample is an integer-histogram sample whose FH() also yields the float conversion,
// mirroring what a real TSDB chunk iterator returns from AtFloatHistogram.
type w5IntHistSample struct {
	t  int64
	h  *histogram.Histogram
	fh *histogram.FloatHistogram
}

func (s w5IntHistSample) T() int64                      { return s.t }
func (s w5IntHistSample) ST() int64                     { return 0 }
func (s w5IntHistSample) F() float64                    { return 0 }
func (s w5IntHistSample) H() *histogram.Histogram       { return s.h }
func (s w5IntHistSample) FH() *histogram.FloatHistogram { return s.fh }
func (s w5IntHistSample) Type() chunkenc.ValueType      { return chunkenc.ValHistogram }
func (s w5IntHistSample) Copy() chunks.Sample           { return s }

// w5ListSeries is storage.ListSeries but its iterator never hands out the stored histogram
// pointers: real TSDB iterators copy into the caller's reuse buffer, and MQE mutates what it is
// given in place, so sharing the stored objects corrupts the dataset between queries.
type w5ListSeries struct {
	lbls    labels.Labels
	samples []chunks.Sample
}

func (s w5ListSeries) Labels() labels.Labels { return s.lbls }

func (s w5ListSeries) Iterator(chunkenc.Iterator) chunkenc.Iterator {
	return &w5CopyIter{Iterator: storage.NewListSeriesIterator(w5Samples(s.samples))}
}

type w5Samples []chunks.Sample

func (s w5Samples) Get(i int) chunks.Sample { return s[i] }
func (s w5Samples) Len() int                { return len(s) }

type w5CopyIter struct{ chunkenc.Iterator }

func (it *w5CopyIter) AtHistogram(h *histogram.Histogram) (int64, *histogram.Histogram) {
	t, src := it.Iterator.AtHistogram(nil)
	if src == nil {
		return t, nil
	}
	if h != nil {
		src.CopyTo(h)
		return t, h
	}
	return t, src.Copy()
}

func (it *w5CopyIter) AtFloatHistogram(fh *histogram.FloatHistogram) (int64, *histogram.FloatHistogram) {
	t, src := it.Iterator.AtFloatHistogram(nil)
	if src == nil {
		return t, nil
	}
	if fh != nil {
		src.CopyTo(fh)
		return t, fh
	}
	return t, src.Copy()
}
