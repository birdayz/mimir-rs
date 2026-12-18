// SPDX-License-Identifier: AGPL-3.0-only
// W45 query-engine conformance oracle: parser registry and direct MQE operator memory accounting.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/prompb"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/promql/parser/posrange"
	"github.com/prometheus/prometheus/storage/remote"
	"github.com/prometheus/prometheus/util/annotations"

	"github.com/grafana/mimir/pkg/querier/stats"
	"github.com/grafana/mimir/pkg/streamingpromql"
	"github.com/grafana/mimir/pkg/streamingpromql/operators"
	"github.com/grafana/mimir/pkg/streamingpromql/operators/aggregations"
	"github.com/grafana/mimir/pkg/streamingpromql/operators/binops"
	"github.com/grafana/mimir/pkg/streamingpromql/operators/functions"
	"github.com/grafana/mimir/pkg/streamingpromql/operators/scalars"
	"github.com/grafana/mimir/pkg/streamingpromql/planning"
	"github.com/grafana/mimir/pkg/streamingpromql/types"
	"github.com/grafana/mimir/pkg/util/limiter"
)

func init() {
	extraCommands["w45-query-oracles"] = cmdW45QueryOracles
}

type w45Request struct {
	Op         string   `json:"op"`
	Expr       string   `json:"expr,omitempty"`
	Series     int      `json:"series,omitempty"`
	Points     int      `json:"points,omitempty"`
	StepMs     int64    `json:"step_ms,omitempty"`
	Scalar     float64  `json:"scalar,omitempty"`
	ScalarLeft bool     `json:"scalar_left,omitempty"`
	Bool       bool     `json:"bool,omitempty"`
	Group      []string `json:"group,omitempty"`
	Without    bool     `json:"without,omitempty"`
	Quantile   *float64 `json:"quantile,omitempty"`
	Function   string   `json:"function,omitempty"`
	Histogram  bool     `json:"histogram,omitempty"`
	Queries    []string `json:"queries,omitempty"`
}

type w45Source struct {
	Source string `json:"source"`
	Bytes  uint64 `json:"bytes"`
}

type w45Case struct {
	Op             string      `json:"op"`
	Error          string      `json:"error,omitempty"`
	Warnings       []string    `json:"warnings,omitempty"`
	Infos          []string    `json:"infos,omitempty"`
	Floats         []w45Point  `json:"floats,omitempty"`
	Histograms     int         `json:"histograms,omitempty"`
	Current        []w45Source `json:"current,omitempty"`
	CurrentBySrc   []uint64    `json:"current_by_source,omitempty"`
	PeakBefore     uint64      `json:"peak_before,omitempty"`
	Peak           uint64      `json:"peak,omitempty"`
	Experimental   *bool       `json:"experimental,omitempty"`
	FunctionExists bool        `json:"function_exists,omitempty"`
	Formatted      string      `json:"formatted,omitempty"`
}

type w45Point struct {
	T int64    `json:"t"`
	F float64  `json:"f,omitempty"`
	H *w45Hist `json:"h,omitempty"`
}

type w45Hist struct {
	Count  float64 `json:"count"`
	Sum    float64 `json:"sum"`
	Schema int32   `json:"schema"`
}

func cmdW45QueryOracles(input []byte) (any, error) {
	var req w45Request
	if err := json.Unmarshal(input, &req); err != nil {
		return nil, err
	}
	switch req.Op {
	case "parser-functions":
		return w45ParserFunctions(req), nil
	case "parse-error":
		return w45ParseError(req.Expr), nil
	case "format-function":
		return w45FormatFunction(req.Expr), nil
	case "vector-scalar":
		return w45VectorScalar(req)
	case "aggregation":
		return w45Aggregation(req)
	case "range-function":
		return w45RangeFunction(req)
	case "double-exponential-error":
		return w45DoubleExponentialError(req.Scalar), nil
	case "memory-limit":
		return w45MemoryLimit(), nil
	case "remote-read-invalid-matcher-type":
		return w45RemoteReadMatcherType(), nil
	case "query-memory-limit":
		return w45QueryMemoryLimit(req), nil
	default:
		return nil, fmt.Errorf("unknown op %q", req.Op)
	}
}

func w45ParseError(expr string) w45Case {
	out := w45Case{Op: "parse-error"}
	p := parser.NewParser(parser.Options{
		EnableExperimentalFunctions: true,
		EnableBinopFillModifiers:    true,
		EnableUnquotedUTF8Names:     true,
	})
	_, err := p.ParseExpr(expr)
	if err != nil {
		out.Error = err.Error()
	}
	return out
}

func w45ParserFunctions(req w45Request) w45Case {
	out := w45Case{Op: "parser-functions"}
	f := parser.Functions[req.Expr]
	if f == nil {
		return out
	}
	out.FunctionExists = true
	exp := f.Experimental
	out.Experimental = &exp
	out.Formatted = f.Name
	return out
}

func w45FormatFunction(expr string) w45Case {
	out := w45Case{Op: "format-function"}
	p := parser.NewParser(parser.Options{
		EnableExperimentalFunctions: true,
		EnableBinopFillModifiers:    true,
		EnableUnquotedUTF8Names:     true,
	})
	e, err := p.ParseExpr(expr)
	if err != nil {
		out.Error = err.Error()
		return out
	}
	out.Formatted = e.String()
	return out
}

func w45DoubleExponentialError(factor float64) w45Case {
	return w45Case{
		Op:    "double-exponential-error",
		Error: fmt.Sprintf("invalid smoothing factor. Expected: 0 < sf < 1, got: %f", factor),
	}
}

func w45Labels(i int) labels.Labels {
	return labels.FromStrings("__name__", "m", "job", fmt.Sprintf("job-%d", i), "instance", fmt.Sprintf("i-%d", i))
}

func w45PointSlices(n int) []promql.FPoint {
	out := make([]promql.FPoint, n)
	for i := range out {
		out[i] = promql.FPoint{T: int64(i) * 60_000, F: float64(i)}
	}
	return out
}

func w45Histogram(i int) *histogram.FloatHistogram {
	return &histogram.FloatHistogram{
		CounterResetHint: histogram.UnknownCounterReset,
		Schema:           0,
		ZeroThreshold:    0.001,
		ZeroCount:        1,
		Count:            float64(10 + i),
		Sum:              float64(20 + i),
		PositiveSpans:    []histogram.Span{{Offset: 0, Length: 2}},
		PositiveBuckets:  []float64{1, 2},
		NegativeSpans:    []histogram.Span{{Offset: 0, Length: 1}},
		NegativeBuckets:  []float64{3},
	}
}

func w45InstantVectorData(n int, hist bool) types.InstantVectorSeriesData {
	if !hist {
		return types.InstantVectorSeriesData{Floats: w45PointSlices(n)}
	}
	points := make([]promql.HPoint, n)
	for i := range points {
		points[i] = promql.HPoint{T: int64(i) * 60_000, H: w45Histogram(i)}
	}
	return types.InstantVectorSeriesData{Histograms: points}
}

func w45InstantVectorDataTracked(n int, hist bool, tracker *limiter.MemoryConsumptionTracker) (types.InstantVectorSeriesData, error) {
	if !hist {
		points, err := types.FPointSlicePool.Get(n, tracker)
		if err != nil {
			return types.InstantVectorSeriesData{}, err
		}
		points = append(points, w45PointSlices(n)...)
		return types.InstantVectorSeriesData{Floats: points}, nil
	}
	points, err := types.HPointSlicePool.Get(n, tracker)
	if err != nil {
		return types.InstantVectorSeriesData{}, err
	}
	for i := 0; i < n; i++ {
		points = append(points, promql.HPoint{T: int64(i) * 60_000, H: w45Histogram(i)})
	}
	return types.InstantVectorSeriesData{Histograms: points}, nil
}

func w45MemorySnapshot(t *limiter.MemoryConsumptionTracker, sources []limiter.MemoryConsumptionSource) []w45Source {
	out := make([]w45Source, 0, len(sources))
	for _, s := range sources {
		out = append(out, w45Source{Source: s.String(), Bytes: t.CurrentEstimatedMemoryConsumptionBytesBySource(s)})
	}
	return out
}

func w45TimeRange(points int, stepMs int64) types.QueryTimeRange {
	if stepMs == 0 {
		stepMs = 60_000
	}
	return types.NewRangeQueryTimeRange(
		time.UnixMilli(0),
		time.UnixMilli(int64(max(points-1, 0))*stepMs),
		time.Duration(stepMs)*time.Millisecond,
	)
}

func w45VectorScalar(req w45Request) (w45Case, error) {
	out := w45Case{Op: "vector-scalar"}
	ctx := context.Background()
	tr := w45TimeRange(req.Points, req.StepMs)
	memTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)
	op := parser.ItemType(parser.ADD)
	if req.Bool {
		op = parser.ItemType(parser.EQLC)
	}
	scalarOp := scalars.NewScalarConstant(req.Scalar, tr, memTracker, posrange.PositionRange{})
	inputData, err := w45InstantVectorDataTracked(req.Points, req.Histogram, memTracker)
	if err != nil {
		return out, err
	}
	out.PeakBefore = memTracker.PeakEstimatedMemoryConsumptionBytes()
	vec := &operators.TestOperator{
		Series:                   []labels.Labels{w45Labels(0)},
		Data:                     []types.InstantVectorSeriesData{inputData},
		MemoryConsumptionTracker: memTracker,
	}
	params := &planning.OperatorParameters{
		MemoryConsumptionTracker: memTracker,
		QueryParameters:          &planning.QueryParameters{},
	}
	operator, err := binops.NewVectorScalarBinaryOperation(scalarOp, vec, req.ScalarLeft, op, req.Bool, tr, params, posrange.PositionRange{})
	if err != nil {
		return out, err
	}
	defer operator.Close()
	if _, err := operator.SeriesMetadata(ctx, nil); err != nil {
		return out, err
	}
	data, err := operator.NextSeries(ctx)
	if err != nil {
		return out, err
	}
	for _, p := range data.Floats {
		out.Floats = append(out.Floats, w45Point{T: p.T, F: p.F})
	}
	out.Histograms = len(data.Histograms)
	// The operator returns the input slices for float-only / histogram-only series.
	out.Current = w45MemorySnapshot(memTracker, []limiter.MemoryConsumptionSource{
		limiter.FPointSlices, limiter.HPointSlices,
	})
	out.CurrentBySrc = []uint64{
		memTracker.CurrentEstimatedMemoryConsumptionBytesBySource(limiter.FPointSlices),
		memTracker.CurrentEstimatedMemoryConsumptionBytesBySource(limiter.HPointSlices),
	}
	out.Peak = memTracker.PeakEstimatedMemoryConsumptionBytes()
	return out, nil
}

func w45Aggregation(req w45Request) (w45Case, error) {
	out := w45Case{Op: "aggregation"}
	ctx := context.Background()
	tr := w45TimeRange(req.Points, req.StepMs)
	memTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)
	series := make([]types.SeriesMetadata, 0, req.Series)
	data := make([]types.InstantVectorSeriesData, 0, req.Series)
	for i := 0; i < req.Series; i++ {
		series = append(series, types.SeriesMetadata{Labels: w45Labels(i)})
		data = append(data, w45InstantVectorData(req.Points, req.Histogram))
	}
	agg, err := aggregations.NewAggregator(parser.SUM, req.Group, req.Without, memTracker, tr, posrange.PositionRange{})
	if err != nil {
		return out, err
	}
	metadata, err := agg.ComputeGroups(series)
	if err != nil {
		return out, err
	}
	types.SeriesMetadataSlicePool.Put(&metadata, memTracker)
	for i := range data {
		if err := agg.AccumulateNextInnerSeries(data[i], false); err != nil {
			return out, err
		}
	}
	out.Current = w45MemorySnapshot(memTracker, []limiter.MemoryConsumptionSource{
		limiter.CounterResetHintSlices,
		limiter.GroupPointerSlices,
		limiter.AggregationGroup,
		limiter.Float64Slices,
		limiter.HistogramPointerSlices,
	})
	out.CurrentBySrc = []uint64{
		memTracker.CurrentEstimatedMemoryConsumptionBytesBySource(limiter.CounterResetHintSlices),
		memTracker.CurrentEstimatedMemoryConsumptionBytesBySource(limiter.GroupPointerSlices),
		memTracker.CurrentEstimatedMemoryConsumptionBytesBySource(limiter.AggregationGroup),
		memTracker.CurrentEstimatedMemoryConsumptionBytesBySource(limiter.Float64Slices),
		memTracker.CurrentEstimatedMemoryConsumptionBytesBySource(limiter.HistogramPointerSlices),
	}
	agg.FinishedReading()
	return out, nil
}

func w45RangeFunction(req w45Request) (w45Case, error) {
	out := w45Case{Op: "range-function"}
	ctx := context.Background()
	tr := w45TimeRange(req.Points, req.StepMs)
	memTracker := limiter.NewUnlimitedMemoryConsumptionTracker(ctx)
	floats := types.NewFPointRingBuffer(memTracker)
	defer floats.Close()
	for _, p := range w45PointSlices(req.Points) {
		if err := floats.Append(p); err != nil {
			return out, err
		}
	}
	histograms := types.NewHPointRingBuffer(memTracker)
	defer histograms.Close()
	step := &types.RangeVectorStepData{
		Floats:     floats.ViewAll(nil),
		Histograms: histograms.ViewAll(nil),
		StepT:      int64(max(req.Points-1, 0)) * tr.IntervalMilliseconds,
		RangeStart: 0,
		RangeEnd:   int64(max(req.Points-1, 0)) * tr.IntervalMilliseconds,
	}
	var def func(*types.RangeVectorStepData, []types.ScalarData, types.QueryTimeRange, types.EmitAnnotationFunc, *limiter.MemoryConsumptionTracker) (float64, bool, *histogram.FloatHistogram, error)
	switch req.Function {
	case "quantile_over_time":
		def = functions.QuantileOverTime.StepFunc
	case "mad_over_time":
		def = functions.MadOverTime.StepFunc
	case "double_exponential_smoothing":
		def = functions.DoubleExponentialSmoothing.StepFunc
	default:
		return out, fmt.Errorf("unknown function %q", req.Function)
	}
	q := 0.5
	if req.Quantile != nil {
		q = *req.Quantile
	}
	args := make([]types.ScalarData, 2)
	for i := range args {
		args[i].Samples = make([]promql.FPoint, tr.StepCount)
		for j := range args[i].Samples {
			args[i].Samples[j] = promql.FPoint{T: tr.StartT + int64(j)*tr.IntervalMilliseconds, F: q}
		}
	}
	if req.Function == "double_exponential_smoothing" {
		args[0].Samples[tr.PointIndex(step.StepT)].F = req.Scalar
	}
	var warnings annotations.Annotations
	emit := func(generator types.AnnotationGenerator) {
		if err := generator("m", posrange.PositionRange{}); err != nil {
			if warnings == nil {
				warnings = annotations.Annotations{}
			}
			warnings.Add(err)
		}
	}
	out.PeakBefore = memTracker.PeakEstimatedMemoryConsumptionBytes()
	f, hasFloat, _, err := def(step, args, tr, emit, memTracker)
	if err != nil {
		out.Error = err.Error()
	} else if hasFloat {
		out.Floats = []w45Point{{T: step.StepT, F: f}}
	}
	out.Warnings, _ = warnings.AsStrings(req.Expr, 0, 0)
	out.Current = w45MemorySnapshot(memTracker, []limiter.MemoryConsumptionSource{limiter.Float64Slices})
	out.CurrentBySrc = []uint64{memTracker.CurrentEstimatedMemoryConsumptionBytesBySource(limiter.Float64Slices)}
	out.Peak = memTracker.PeakEstimatedMemoryConsumptionBytes()
	return out, nil
}

func w45MemoryLimit() w45Case {
	out := w45Case{Op: "memory-limit"}
	counter := prometheus.NewCounter(prometheus.CounterOpts{Name: "w45_rejected_total"})
	memTracker := limiter.NewMemoryConsumptionTracker(context.Background(), 1, counter, "")
	if err := memTracker.IncreaseMemoryConsumption(2, limiter.FPointSlices); err != nil {
		out.Error = err.Error()
	}
	return out
}

func w45RemoteReadMatcherType() w45Case {
	out := w45Case{Op: "remote-read-invalid-matcher-type"}
	_, err := remote.FromLabelMatchers([]*prompb.LabelMatcher{{Type: 7, Name: "foo", Value: "bar"}})
	if err != nil {
		out.Error = err.Error()
	}
	return out
}

// w45Quiet runs f with stdout redirected to /dev/null. Upstream's evaluator prints a
// "PREPFAIL ..." debug line to stdout when a prepare step fails, which would corrupt the
// oracle's JSON output.
func w45Quiet(f func()) {
	orig := os.Stdout
	devNull, err := os.OpenFile(os.DevNull, os.O_WRONLY, 0)
	if err != nil {
		f()
		return
	}
	os.Stdout = devNull
	defer func() {
		os.Stdout = orig
		_ = devNull.Close()
	}()
	f()
}

func w45QueryMemoryLimit(req w45Request) []w45Case {
	queryable := w4BuildQueryable([]w4PromSeries{{
		Labels: []LabelJSON{{Name: "__name__", Value: "m"}, {Name: "job", Value: "j0"}},
		Samples: []ChunkSampleJSON{
			{T: 0, V: 1},
			{T: 60_000, V: 2},
			{T: 120_000, V: 3},
			{T: 180_000, V: 4},
		},
	}})
	out := make([]w45Case, 0, len(req.Queries))
	for _, expr := range req.Queries {
		c := w45Case{Op: "query-memory-limit"}
		opts := streamingpromql.NewTestEngineOpts()
		limits := streamingpromql.NewStaticQueryLimitsProvider()
		limits.MaxEstimatedMemoryConsumptionPerQuery = 1
		opts.Limits = limits
		planner, err := streamingpromql.NewQueryPlanner(opts, streamingpromql.NewMaximumSupportedVersionQueryPlanVersionProvider())
		if err != nil {
			c.Error = err.Error()
			out = append(out, c)
			continue
		}
		engine, err := streamingpromql.NewEngine(opts, stats.NewQueryMetrics(nil), planner)
		if err != nil {
			c.Error = err.Error()
			out = append(out, c)
			continue
		}
		var query promql.Query
		w45Quiet(func() {
			query, err = engine.NewInstantQuery(context.Background(), queryable, nil, expr, time.UnixMilli(180_000))
		})
		if err != nil {
			c.Error = err.Error()
			out = append(out, c)
			continue
		}
		var res *promql.Result
		w45Quiet(func() {
			res = query.Exec(context.Background())
		})
		if res.Err != nil {
			c.Error = res.Err.Error()
		}
		query.Close()
		out = append(out, c)
	}
	return out
}
