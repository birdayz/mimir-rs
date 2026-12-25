// SPDX-License-Identifier: AGPL-3.0-only
// Wave 4 Tier-1 PromQL / StreamingPromQL differential oracle.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strconv"
	"time"

	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/util/annotations"

	"github.com/grafana/mimir/pkg/querier/stats"
	"github.com/grafana/mimir/pkg/streamingpromql"
)

type w4PromSeries struct {
	Labels     []LabelJSON       `json:"labels"`
	Samples    []ChunkSampleJSON `json:"samples,omitempty"`
	Histograms []HistogramJSON   `json:"histograms,omitempty"`
}

type w4PromQuery struct {
	Expr               string `json:"expr"`
	StartMs            int64  `json:"start_ms"`
	EndMs              int64  `json:"end_ms"`
	StepMs             int64  `json:"step_ms"`
	Instant            bool   `json:"instant,omitempty"`
	DelayedNameRemoval bool   `json:"delayed_name_removal,omitempty"`
}

type w4PromRequest struct {
	Engine  string         `json:"engine,omitempty"`
	Series  []w4PromSeries `json:"series,omitempty"`
	Queries []w4PromQuery  `json:"queries"`
}

type w4PromSample struct {
	Metric   map[string]string `json:"metric,omitempty"`
	T        int64             `json:"t"`
	F        string            `json:"f,omitempty"`
	H        *HistogramJSON    `json:"h,omitempty"`
	DropName bool              `json:"drop_name,omitempty"`
}

type w4PromSeriesResult struct {
	Metric   map[string]string `json:"metric,omitempty"`
	Floats   []ChunkSampleJSON `json:"floats,omitempty"`
	Hists    []HistogramJSON   `json:"hists,omitempty"`
	DropName bool              `json:"drop_name,omitempty"`
}

type w4PromQueryResult struct {
	Type     string               `json:"type"`
	Error    string               `json:"error,omitempty"`
	Warnings []string             `json:"warnings,omitempty"`
	Infos    []string             `json:"infos,omitempty"`
	Vector   []w4PromSample       `json:"vector,omitempty"`
	Matrix   []w4PromSeriesResult `json:"matrix,omitempty"`
	Scalar   *w4PromSample        `json:"scalar,omitempty"`
	String   *w4PromSample        `json:"string,omitempty"`
}

type w4PromResponse struct {
	Results []w4PromQueryResult `json:"results"`
}

func w4Float(v float64) string {
	switch {
	case math.IsNaN(v):
		return "NaN"
	case math.IsInf(v, 1):
		return "+Inf"
	case math.IsInf(v, -1):
		return "-Inf"
	case v == 0 && math.Signbit(v):
		return "-0"
	}
	return strconv.FormatFloat(v, 'g', -1, 64)
}

func w4HistogramJSON(t int64, h *histogram.FloatHistogram) HistogramJSON {
	if h == nil {
		return HistogramJSON{}
	}
	return HistogramJSON{
		TimestampMs:    t,
		Schema:         h.Schema,
		ZeroThreshold:  h.ZeroThreshold,
		ZeroCountFloat: h.ZeroCount,
		CountFloat:     h.Count,
		Sum:            h.Sum,
		ResetHint:      uint32(h.CounterResetHint),
		IsFloat:        true,
		PositiveSpans:  fromSpansProm(h.PositiveSpans),
		PositiveCounts: slicesClone(h.PositiveBuckets),
		NegativeSpans:  fromSpansProm(h.NegativeSpans),
		NegativeCounts: slicesClone(h.NegativeBuckets),
		CustomValues:   slicesClone(h.CustomValues),
	}
}

func w4LabelsFromJSON(in []LabelJSON) labels.Labels {
	out := make([]labels.Label, 0, len(in))
	for _, l := range in {
		out = append(out, labels.Label{Name: l.Name, Value: l.Value})
	}
	return labels.New(out...)
}

func w4LabelsToMap(ls labels.Labels) map[string]string {
	out := map[string]string{}
	ls.Range(func(l labels.Label) { out[l.Name] = l.Value })
	return out
}

func w4SamplesFromSeries(s w4PromSeries) []chunks.Sample {
	out := make([]chunks.Sample, 0, len(s.Samples)+len(s.Histograms))
	for _, sample := range s.Samples {
		out = append(out, sampleWithFloat{st: sample.ST, t: sample.T, f: sample.V})
	}
	for _, h := range s.Histograms {
		if h.IsFloat {
			out = append(out, sampleWithFloatHistogram{st: h.ST, t: h.TimestampMs, fh: toPromFloatHistogram(h)})
		} else {
			out = append(out, sampleWithHistogram{st: h.ST, t: h.TimestampMs, h: toPromHistogram(h)})
		}
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].T() < out[j].T() })
	return out
}

type sampleWithFloat struct {
	st, t int64
	f     float64
}

func (s sampleWithFloat) T() int64                      { return s.t }
func (s sampleWithFloat) ST() int64                     { return s.st }
func (s sampleWithFloat) F() float64                    { return s.f }
func (s sampleWithFloat) H() *histogram.Histogram       { return nil }
func (s sampleWithFloat) FH() *histogram.FloatHistogram { return nil }
func (s sampleWithFloat) Type() chunkenc.ValueType      { return chunkenc.ValFloat }
func (s sampleWithFloat) Copy() chunks.Sample           { return s }

type sampleWithHistogram struct {
	st, t int64
	h     *histogram.Histogram
}

func (s sampleWithHistogram) T() int64                      { return s.t }
func (s sampleWithHistogram) ST() int64                     { return s.st }
func (s sampleWithHistogram) F() float64                    { return 0 }
func (s sampleWithHistogram) H() *histogram.Histogram       { return s.h }
func (s sampleWithHistogram) FH() *histogram.FloatHistogram { return nil }
func (s sampleWithHistogram) Type() chunkenc.ValueType      { return chunkenc.ValHistogram }
func (s sampleWithHistogram) Copy() chunks.Sample           { return s }

type sampleWithFloatHistogram struct {
	st, t int64
	fh    *histogram.FloatHistogram
}

func (s sampleWithFloatHistogram) T() int64                      { return s.t }
func (s sampleWithFloatHistogram) ST() int64                     { return s.st }
func (s sampleWithFloatHistogram) F() float64                    { return 0 }
func (s sampleWithFloatHistogram) H() *histogram.Histogram       { return nil }
func (s sampleWithFloatHistogram) FH() *histogram.FloatHistogram { return s.fh }
func (s sampleWithFloatHistogram) Type() chunkenc.ValueType      { return chunkenc.ValFloatHistogram }
func (s sampleWithFloatHistogram) Copy() chunks.Sample           { return s }

type w4SeriesSet struct {
	series []storage.Series
	idx    int
}

func (s *w4SeriesSet) Next() bool                       { s.idx++; return s.idx < len(s.series) }
func (s *w4SeriesSet) At() storage.Series               { return s.series[s.idx] }
func (s *w4SeriesSet) Err() error                       { return nil }
func (s *w4SeriesSet) Warnings() annotations.Annotations { return nil }

type w4PromQuerier struct{ series []storage.Series }

func (q *w4PromQuerier) LabelValues(context.Context, string, *storage.LabelHints, ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	return nil, nil, nil
}
func (q *w4PromQuerier) LabelNames(context.Context, *storage.LabelHints, ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	return nil, nil, nil
}
func (q *w4PromQuerier) Close() error { return nil }
func (q *w4PromQuerier) Select(_ context.Context, sortSeries bool, _ *storage.SelectHints, matchers ...*labels.Matcher) storage.SeriesSet {
	out := make([]storage.Series, 0, len(q.series))
	for _, s := range q.series {
		match := true
		for _, m := range matchers {
			if !m.Matches(s.Labels().Get(m.Name)) {
				match = false
				break
			}
		}
		if match {
			out = append(out, s)
		}
	}
	if sortSeries {
		sort.Slice(out, func(i, j int) bool { return labels.Compare(out[i].Labels(), out[j].Labels()) < 0 })
	}
	return &w4SeriesSet{series: out, idx: -1}
}

type w4PromQueryable struct{ series []storage.Series }

func (q *w4PromQueryable) Querier(_, _ int64) (storage.Querier, error) {
	return &w4PromQuerier{series: q.series}, nil
}

func w4BuildQueryable(in []w4PromSeries) storage.Queryable {
	series := make([]storage.Series, 0, len(in))
	for _, s := range in {
		series = append(series, storage.NewListSeries(w4LabelsFromJSON(s.Labels), w4SamplesFromSeries(s)))
	}
	return &w4PromQueryable{series: series}
}

func w4SampleFromProm(s promql.Sample) w4PromSample {
	out := w4PromSample{Metric: w4LabelsToMap(s.Metric), T: s.T, F: w4Float(s.F), DropName: s.DropName}
	if s.H != nil {
		h := w4HistogramJSON(s.T, s.H)
		out.H = &h
	}
	return out
}

func w4ResultToJSON(res *promql.Result, query string) w4PromQueryResult {
	out := w4PromQueryResult{}
	if res == nil {
		out.Error = "nil result"
		out.Type = "error"
		return out
	}
	w, i := res.Warnings.AsStrings(query, 0, 0)
	sort.Strings(w)
	sort.Strings(i)
	out.Warnings = w
	out.Infos = i
	if res.Err != nil {
		out.Type = "error"
		out.Error = res.Err.Error()
		return out
	}
	switch v := res.Value.(type) {
	case promql.Vector:
		out.Type = "vector"
		for _, s := range v {
			out.Vector = append(out.Vector, w4SampleFromProm(s))
		}
	case promql.Matrix:
		out.Type = "matrix"
		for _, s := range v {
			ms := w4PromSeriesResult{Metric: w4LabelsToMap(s.Metric), DropName: s.DropName}
			for _, p := range s.Floats {
				ms.Floats = append(ms.Floats, ChunkSampleJSON{T: p.T, V: p.F})
			}
			for _, p := range s.Histograms {
				ms.Hists = append(ms.Hists, w4HistogramJSON(p.T, p.H))
			}
			out.Matrix = append(out.Matrix, ms)
		}
	case promql.Scalar:
		out.Type = "scalar"
		out.Scalar = &w4PromSample{T: v.T, F: w4Float(v.V)}
	case promql.String:
		out.Type = "string"
		out.String = &w4PromSample{T: v.T, F: v.V}
	default:
		out.Type = fmt.Sprintf("%T", res.Value)
	}
	return out
}

func msToTime(ms int64) time.Time { return time.UnixMilli(ms).UTC() }

func w4PrometheusEngine(delayed bool) promql.QueryEngine {
	return promql.NewEngine(promql.EngineOpts{
		MaxSamples:               10000000,
		Timeout:                  100 * time.Second,
		LookbackDelta:            5 * time.Minute,
		EnableAtModifier:         true,
		EnableNegativeOffset:     true,
		EnableDelayedNameRemoval: delayed,
		NoStepSubqueryIntervalFn: func(int64) int64 { return 60000 },
		Parser: parser.NewParser(parser.Options{
			EnableExperimentalFunctions: true,
			EnableBinopFillModifiers:    true,
			EnableUnquotedUTF8Names:     true,
		}),
	})
}

func w4MimirEngine(delayed bool) (*streamingpromql.Engine, error) {
	return w4MimirEngineWithOpts(streamingpromql.NewTestEngineOpts(), delayed)
}

func w4MimirEngineWithOpts(opts streamingpromql.EngineOpts, delayed bool) (*streamingpromql.Engine, error) {
	limits := streamingpromql.NewStaticQueryLimitsProvider()
	limits.EnableDelayedNameRemoval = delayed
	opts.Limits = limits
	planner, err := streamingpromql.NewQueryPlanner(opts, streamingpromql.NewMaximumSupportedVersionQueryPlanVersionProvider())
	if err != nil {
		return nil, err
	}
	return streamingpromql.NewEngine(opts, stats.NewQueryMetrics(nil), planner)
}

func w4EngineQuery(engine promql.QueryEngine, q storage.Queryable, query w4PromQuery) w4PromQueryResult {
	ctx := context.Background()
	var (
		res *promql.Result
		err error
	)
	if query.Instant {
		var qry promql.Query
		qry, err = engine.NewInstantQuery(ctx, q, nil, query.Expr, msToTime(query.StartMs))
		if err == nil {
			res = qry.Exec(ctx)
			qry.Close()
		}
	} else {
		var qry promql.Query
		qry, err = engine.NewRangeQuery(ctx, q, nil, query.Expr, msToTime(query.StartMs), msToTime(query.EndMs), time.Duration(query.StepMs)*time.Millisecond)
		if err == nil {
			res = qry.Exec(ctx)
			qry.Close()
		}
	}
	if err != nil {
		return w4PromQueryResult{Type: "error", Error: err.Error()}
	}
	return w4ResultToJSON(res, query.Expr)
}

func cmdPromQuery(input []byte) (*w4PromResponse, error) {
	var req w4PromRequest
	if err := json.Unmarshal(input, &req); err != nil {
		return nil, err
	}
	queryable := w4BuildQueryable(req.Series)
	out := &w4PromResponse{}
	for _, q := range req.Queries {
		switch req.Engine {
		case "prometheus":
			out.Results = append(out.Results, w4EngineQuery(w4PrometheusEngine(q.DelayedNameRemoval), queryable, q))
		case "mimir":
			engine, err := w4MimirEngine(q.DelayedNameRemoval)
			if err != nil {
				return nil, err
			}
			out.Results = append(out.Results, w4EngineQuery(engine, queryable, q))
		default:
			return nil, fmt.Errorf("unknown engine %q", req.Engine)
		}
	}
	return out, nil
}

func cmdPromParserCheck(input []byte) (*w4PromResponse, error) {
	var req w4PromRequest
	if err := json.Unmarshal(input, &req); err != nil {
		return nil, err
	}
	out := &w4PromResponse{}
	for _, q := range req.Queries {
		p := parser.NewParser(parser.Options{
			EnableExperimentalFunctions: true,
			EnableBinopFillModifiers:    true,
			EnableUnquotedUTF8Names:     true,
		})
		expr, err := p.ParseExpr(q.Expr)
		if err != nil {
			out.Results = append(out.Results, w4PromQueryResult{Type: "error", Error: err.Error()})
			continue
		}
		out.Results = append(out.Results, w4PromQueryResult{
			Type: "ok", String: &w4PromSample{F: expr.String()},
		})
	}
	return out, nil
}
