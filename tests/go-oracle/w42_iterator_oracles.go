// SPDX-License-Identifier: AGPL-3.0-only
// W42 Tier-1 Go oracle: real upstream batch, chain and streaming PromQL iterators.
//
// Upstream references:
// - pkg/querier/batch/{batch,chunk,merge,non_overlapping,stream}.go
// - vendor/github.com/prometheus/prometheus/storage/merge.go
// - pkg/streamingpromql/operators/selectors/{instant,range}_vector_selector.go
// - pkg/streamingpromql/operators/functions/{function_over_range_vector,rate_increase,range_vectors}.go

package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"math"
	"sort"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"

	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/querier/batch"
	"github.com/grafana/mimir/pkg/storage/chunk"
	mimirseries "github.com/grafana/mimir/pkg/storage/series"
	"github.com/grafana/mimir/pkg/streamingpromql/operators/functions"
	"github.com/grafana/mimir/pkg/streamingpromql/operators/selectors"
	"github.com/grafana/mimir/pkg/streamingpromql/types"
	"github.com/grafana/mimir/pkg/util/limiter"
)

type w42Span struct {
	Offset int32  `json:"offset"`
	Length uint32 `json:"length"`
}

type w42Hist struct {
	ST                int64     `json:"st,omitempty"`
	T                 int64     `json:"t,omitempty"`
	ResetHint         uint32    `json:"reset_hint,omitempty"`
	Schema            int32     `json:"schema,omitempty"`
	ZeroThresholdBits uint64    `json:"zero_threshold_bits,omitempty"`
	ZeroCountBits     uint64    `json:"zero_count_bits,omitempty"`
	CountBits         uint64    `json:"count_bits,omitempty"`
	SumBits           uint64    `json:"sum_bits,omitempty"`
	ZeroCountInt      uint64    `json:"zero_count_int,omitempty"`
	CountInt          uint64    `json:"count_int,omitempty"`
	PositiveSpans     []w42Span `json:"positive_spans,omitempty"`
	PositiveBuckets   []uint64  `json:"positive_buckets_bits,omitempty"`
	NegativeSpans     []w42Span `json:"negative_spans,omitempty"`
	NegativeBuckets   []uint64  `json:"negative_buckets_bits,omitempty"`
	PositiveDeltas    []int64   `json:"positive_deltas,omitempty"`
	NegativeDeltas    []int64   `json:"negative_deltas,omitempty"`
	CustomValues      []uint64  `json:"custom_values_bits,omitempty"`
}

type w42Sample struct {
	ST    int64  `json:"st,omitempty"`
	T     int64  `json:"t"`
	VBits uint64 `json:"v_bits"`
}

type w42Value struct {
	VT    int      `json:"vt"`
	T     int64    `json:"t"`
	ST    int64    `json:"st"`
	VBits uint64   `json:"v_bits"`
	Hist  *w42Hist `json:"hist,omitempty"`
}

type w42Chunk struct {
	Encoding   string      `json:"encoding"`
	From       int64       `json:"from"`
	Through    int64       `json:"through"`
	Samples    []w42Sample `json:"samples,omitempty"`
	Histograms []w42Hist   `json:"histograms,omitempty"`
	RawB64     string      `json:"raw_b64,omitempty"`
}

type w42Op struct {
	Op    string `json:"op"`
	T     int64  `json:"t,omitempty"`
	Count int    `json:"count,omitempty"`
}

type w42OpResult struct {
	VT      int        `json:"vt"`
	Samples []w42Value `json:"samples"`
	Err     string     `json:"err,omitempty"`
}

type w42BatchCase struct {
	Labels []LabelJSON `json:"labels"`
	Chunks []w42Chunk  `json:"chunks"`
	Ops    []w42Op     `json:"ops"`
}

type w42BatchResult struct {
	Ops []w42OpResult `json:"ops"`
}

func w42Float(bits uint64) float64 { return math.Float64frombits(bits) }
func w42Bits(f float64) uint64     { return math.Float64bits(f) }

func w42Spans(in []w42Span) []histogram.Span {
	if len(in) == 0 {
		return nil
	}
	out := make([]histogram.Span, len(in))
	for i, s := range in {
		out[i] = histogram.Span{Offset: s.Offset, Length: s.Length}
	}
	return out
}

func w42Floats(in []uint64) []float64 {
	if len(in) == 0 {
		return nil
	}
	out := make([]float64, len(in))
	for i, b := range in {
		out[i] = w42Float(b)
	}
	return out
}

func w42FloatBits(in []float64) []uint64 {
	if len(in) == 0 {
		return nil
	}
	out := make([]uint64, len(in))
	for i, f := range in {
		out[i] = w42Bits(f)
	}
	return out
}

func (in w42Hist) floatHistogram() *histogram.FloatHistogram {
	return &histogram.FloatHistogram{
		CounterResetHint: histogram.CounterResetHint(in.ResetHint),
		Schema:           in.Schema,
		ZeroThreshold:    w42Float(in.ZeroThresholdBits),
		ZeroCount:        w42Float(in.ZeroCountBits),
		Count:            w42Float(in.CountBits),
		Sum:              w42Float(in.SumBits),
		PositiveSpans:    w42Spans(in.PositiveSpans),
		PositiveBuckets:  w42Floats(in.PositiveBuckets),
		NegativeSpans:    w42Spans(in.NegativeSpans),
		NegativeBuckets:  w42Floats(in.NegativeBuckets),
		CustomValues:     w42Floats(in.CustomValues),
	}
}

func (in w42Hist) intHistogram() *histogram.Histogram {
	return &histogram.Histogram{
		CounterResetHint: histogram.CounterResetHint(in.ResetHint),
		Schema:           in.Schema,
		ZeroThreshold:    w42Float(in.ZeroThresholdBits),
		ZeroCount:        in.ZeroCountInt,
		Count:            in.CountInt,
		Sum:              w42Float(in.SumBits),
		PositiveSpans:    w42Spans(in.PositiveSpans),
		PositiveBuckets:  append([]int64(nil), in.PositiveDeltas...),
		NegativeSpans:    w42Spans(in.NegativeSpans),
		NegativeBuckets:  append([]int64(nil), in.NegativeDeltas...),
		CustomValues:     w42Floats(in.CustomValues),
	}
}

func w42HistFromFloat(t, st int64, h *histogram.FloatHistogram) *w42Hist {
	if h == nil {
		return nil
	}
	return &w42Hist{
		T:                 t,
		ST:                st,
		ResetHint:         uint32(h.CounterResetHint),
		Schema:            h.Schema,
		ZeroThresholdBits: w42Bits(h.ZeroThreshold),
		ZeroCountBits:     w42Bits(h.ZeroCount),
		CountBits:         w42Bits(h.Count),
		SumBits:           w42Bits(h.Sum),
		PositiveSpans:     w42SpansFromProm(h.PositiveSpans),
		PositiveBuckets:   w42FloatBits(h.PositiveBuckets),
		NegativeSpans:     w42SpansFromProm(h.NegativeSpans),
		NegativeBuckets:   w42FloatBits(h.NegativeBuckets),
		CustomValues:      w42FloatBits(h.CustomValues),
	}
}

func w42HistFromInt(t, st int64, h *histogram.Histogram) *w42Hist {
	if h == nil {
		return nil
	}
	return &w42Hist{
		T:                 t,
		ST:                st,
		ResetHint:         uint32(h.CounterResetHint),
		Schema:            h.Schema,
		ZeroThresholdBits: w42Bits(h.ZeroThreshold),
		SumBits:           w42Bits(h.Sum),
		ZeroCountInt:      h.ZeroCount,
		CountInt:          h.Count,
		PositiveSpans:     w42SpansFromProm(h.PositiveSpans),
		PositiveDeltas:    append([]int64(nil), h.PositiveBuckets...),
		NegativeSpans:     w42SpansFromProm(h.NegativeSpans),
		NegativeDeltas:    append([]int64(nil), h.NegativeBuckets...),
		CustomValues:      w42FloatBits(h.CustomValues),
	}
}

func w42SpansFromProm(in []histogram.Span) []w42Span {
	if len(in) == 0 {
		return nil
	}
	out := make([]w42Span, len(in))
	for i, s := range in {
		out[i] = w42Span{Offset: s.Offset, Length: s.Length}
	}
	return out
}

func w42Observe(it chunkenc.Iterator, vt chunkenc.ValueType) w42Value {
	out := w42Value{VT: int(vt), ST: it.AtST()}
	switch vt {
	case chunkenc.ValFloat:
		out.T, out.VBits = it.AtT(), w42Bits(func() float64 { _, f := it.At(); return f }())
	case chunkenc.ValHistogram:
		t, h := it.AtHistogram(nil)
		out.T, out.Hist = t, w42HistFromInt(t, out.ST, h)
	case chunkenc.ValFloatHistogram:
		t, h := it.AtFloatHistogram(nil)
		out.T, out.Hist = t, w42HistFromFloat(t, out.ST, h)
	}
	return out
}

func w42StorageEncoding(enc string) (chunk.Encoding, error) {
	switch enc {
	case "xor":
		return chunk.PrometheusXorChunk, nil
	case "xor2":
		return chunk.PrometheusXor2Chunk, nil
	case "histogram":
		return chunk.PrometheusHistogramChunk, nil
	case "floathistogram":
		return chunk.PrometheusFloatHistogramChunk, nil
	case "histogramst":
		return chunk.PrometheusHistogramSTChunk, nil
	case "floathistogramst":
		return chunk.PrometheusFloatHistogramSTChunk, nil
	default:
		return 0, errors.New("unknown encoding " + enc)
	}
}

func w42PrometheusEncoding(enc string) (chunkenc.Encoding, error) {
	switch enc {
	case "xor":
		return chunkenc.EncXOR, nil
	case "xor2":
		return chunkenc.EncXOR2, nil
	case "histogram":
		return chunkenc.EncHistogram, nil
	case "floathistogram":
		return chunkenc.EncFloatHistogram, nil
	case "histogramst":
		return chunkenc.EncHistogramST, nil
	case "floathistogramst":
		return chunkenc.EncFloatHistogramST, nil
	default:
		return chunkenc.EncNone, errors.New("unknown encoding " + enc)
	}
}

func w42BuildChunk(in w42Chunk) (chunk.Chunk, error) {
	storageEnc, err := w42StorageEncoding(in.Encoding)
	if err != nil {
		return chunk.Chunk{}, err
	}
	enc, err := w42PrometheusEncoding(in.Encoding)
	if err != nil {
		return chunk.Chunk{}, err
	}
	wrapped, err := chunk.NewForEncoding(storageEnc)
	if err != nil {
		return chunk.Chunk{}, err
	}
	if in.RawB64 != "" {
		raw, err := base64.StdEncoding.DecodeString(in.RawB64)
		if err != nil {
			return chunk.Chunk{}, err
		}
		if err := wrapped.UnmarshalFromBuf(raw); err != nil {
			return chunk.Chunk{}, err
		}
		return chunk.NewChunk(labels.EmptyLabels(), wrapped, model.Time(in.From), model.Time(in.Through)), nil
	}

	pc, err := chunkenc.NewEmptyChunk(enc)
	if err != nil {
		return chunk.Chunk{}, err
	}
	app, err := pc.Appender()
	if err != nil {
		return chunk.Chunk{}, err
	}
	switch enc {
	case chunkenc.EncXOR, chunkenc.EncXOR2:
		for _, s := range in.Samples {
			app.Append(s.ST, s.T, w42Float(s.VBits))
		}
	case chunkenc.EncHistogram, chunkenc.EncHistogramST:
		var prev chunkenc.Appender
		for _, h := range in.Histograms {
			newChunk, _, next, err := app.AppendHistogram(prev, h.ST, h.T, h.intHistogram(), true)
			if err != nil {
				return chunk.Chunk{}, err
			}
			if newChunk != nil {
				return chunk.Chunk{}, errors.New("histogram did not fit in one chunk")
			}
			prev, app = app, next
		}
	case chunkenc.EncFloatHistogram, chunkenc.EncFloatHistogramST:
		var prev chunkenc.Appender
		for _, h := range in.Histograms {
			newChunk, _, next, err := app.AppendFloatHistogram(prev, h.ST, h.T, h.floatHistogram(), true)
			if err != nil {
				return chunk.Chunk{}, err
			}
			if newChunk != nil {
				return chunk.Chunk{}, errors.New("float histogram did not fit in one chunk")
			}
			prev, app = app, next
		}
	default:
		return chunk.Chunk{}, errors.New("unsupported encoding")
	}
	pc.Compact()
	if err := wrapped.UnmarshalFromBuf(pc.Bytes()); err != nil {
		return chunk.Chunk{}, err
	}
	return chunk.NewChunk(labels.EmptyLabels(), wrapped, model.Time(in.From), model.Time(in.Through)), nil
}

func w42ObserveFh(it chunkenc.Iterator, vt chunkenc.ValueType, reuse *histogram.FloatHistogram) (w42Value, *histogram.FloatHistogram) {
	out := w42Value{VT: int(vt), ST: it.AtST()}
	switch vt {
	case chunkenc.ValFloat:
		return w42Observe(it, vt), reuse
	case chunkenc.ValHistogram, chunkenc.ValFloatHistogram:
		t, fh := it.AtFloatHistogram(reuse)
		out.T, out.Hist = t, w42HistFromFloat(t, out.ST, fh)
		return out, fh
	}
	return out, reuse
}

func w42RunOps(it chunkenc.Iterator, ops []w42Op) []w42OpResult {
	out := make([]w42OpResult, 0, len(ops))
	var reuse *histogram.FloatHistogram
	for _, op := range ops {
		res := w42OpResult{Samples: []w42Value{}}
		switch op.Op {
		case "next", "next_fh":
			vt := it.Next()
			res.VT = int(vt)
			if vt != chunkenc.ValNone {
				if op.Op == "next_fh" {
					var value w42Value
					value, reuse = w42ObserveFh(it, vt, reuse)
					res.Samples = append(res.Samples, value)
				} else {
					res.Samples = append(res.Samples, w42Observe(it, vt))
				}
			}
		case "seek", "seek_fh":
			vt := it.Seek(op.T)
			res.VT = int(vt)
			if vt != chunkenc.ValNone {
				if op.Op == "seek_fh" {
					var value w42Value
					value, reuse = w42ObserveFh(it, vt, reuse)
					res.Samples = append(res.Samples, value)
				} else {
					res.Samples = append(res.Samples, w42Observe(it, vt))
				}
			}
		case "batch", "batch_st", "batch_fh":
			for i := 0; i < op.Count; i++ {
				vt := it.Next()
				res.VT = int(vt)
				if vt == chunkenc.ValNone {
					break
				}
				if op.Op == "batch_fh" {
					var value w42Value
					value, reuse = w42ObserveFh(it, vt, reuse)
					res.Samples = append(res.Samples, value)
				} else {
					res.Samples = append(res.Samples, w42Observe(it, vt))
				}
			}
		default:
			res.Err = "unknown op " + op.Op
		}
		if err := it.Err(); err != nil {
			res.Err = err.Error()
		}
		out = append(out, res)
	}
	return out
}

func cmdW42BatchMerge(input []byte) (*struct {
	Results []w42BatchResult `json:"results"`
}, error) {
	var in struct {
		Cases []w42BatchCase `json:"cases"`
	}
	if err := json.Unmarshal(input, &in); err != nil {
		return nil, err
	}
	out := &struct {
		Results []w42BatchResult `json:"results"`
	}{Results: make([]w42BatchResult, 0, len(in.Cases))}
	for _, c := range in.Cases {
		chunks := make([]chunk.Chunk, 0, len(c.Chunks))
		for _, ci := range c.Chunks {
			built, err := w42BuildChunk(ci)
			if err != nil {
				return nil, err
			}
			chunks = append(chunks, built)
		}
		it := batchNewChunkMergeIterator(nil, toPromLabels(c.Labels), chunks)
		out.Results = append(out.Results, w42BatchResult{Ops: w42RunOps(it, c.Ops)})
	}
	return out, nil
}

// Indirection keeps the exact upstream constructor visible in this file's imports.
func batchNewChunkMergeIterator(it chunkenc.Iterator, lbls labels.Labels, chunks []chunk.Chunk) chunkenc.Iterator {
	return batch.NewChunkMergeIterator(it, lbls, chunks)
}

type w42ChainChild struct {
	Kind       string      `json:"kind"`
	Labels     []LabelJSON `json:"labels,omitempty"`
	Samples    []w42Sample `json:"samples,omitempty"`
	Histograms []w42Hist   `json:"histograms,omitempty"`
	Err        string      `json:"err,omitempty"`
	Chunk      *w42Chunk   `json:"chunk,omitempty"`
}

type w42ChainCase struct {
	Children []w42ChainChild `json:"children"`
	Ops      []w42Op         `json:"ops"`
}

func w42ConcreteSeries(labelsIn []LabelJSON, samples []w42Sample, hists []w42Hist) storage.Series {
	pairs := make([]model.SamplePair, 0, len(samples))
	for _, s := range samples {
		pairs = append(pairs, model.SamplePair{Timestamp: model.Time(s.T), Value: model.SampleValue(w42Float(s.VBits))})
	}
	histProtos := make([]mimirpb.Histogram, 0, len(hists))
	for _, h := range hists {
		histProtos = append(histProtos, mimirpb.FromFloatHistogramToHistogramProto(h.T, h.floatHistogram()))
	}
	return mimirseries.NewConcreteSeries(toPromLabels(labelsIn), pairs, histProtos)
}

func w42ChainIterator(c w42ChainChild) (chunkenc.Iterator, error) {
	switch c.Kind {
	case "concrete":
		return w42ConcreteSeries(c.Labels, c.Samples, c.Histograms).Iterator(nil), nil
	case "chunk":
		if c.Chunk == nil {
			return nil, errors.New("chunk child missing chunk")
		}
		ch, err := w42BuildChunk(*c.Chunk)
		if err != nil {
			return nil, err
		}
		return batch.NewChunkMergeIterator(nil, labels.EmptyLabels(), []chunk.Chunk{ch}), nil
	case "err":
		return mimirseries.NewErrIterator(errors.New(c.Err)), nil
	default:
		return nil, errors.New("unknown child kind " + c.Kind)
	}
}

func cmdW42ChainSampleIterator(input []byte) (*struct {
	Results []w42BatchResult `json:"results"`
}, error) {
	var in struct {
		Cases []w42ChainCase `json:"cases"`
	}
	if err := json.Unmarshal(input, &in); err != nil {
		return nil, err
	}
	out := &struct {
		Results []w42BatchResult `json:"results"`
	}{Results: make([]w42BatchResult, 0, len(in.Cases))}
	for _, c := range in.Cases {
		iters := make([]chunkenc.Iterator, 0, len(c.Children))
		for _, child := range c.Children {
			it, err := w42ChainIterator(child)
			if err != nil {
				return nil, err
			}
			iters = append(iters, it)
		}
		it := storage.ChainSampleIteratorFromIterators(nil, iters)
		out.Results = append(out.Results, w42BatchResult{Ops: w42RunOps(it, c.Ops)})
	}
	return out, nil
}

type w42Series struct {
	Labels     []LabelJSON `json:"labels"`
	Samples    []w42Sample `json:"samples,omitempty"`
	Histograms []w42Hist   `json:"histograms,omitempty"`
}

type w42InstantCase struct {
	Name                                 string      `json:"name"`
	Series                               []w42Series `json:"series"`
	StartT                               int64       `json:"start_t"`
	EndT                                 int64       `json:"end_t"`
	Interval                             int64       `json:"interval"`
	Instant                              bool        `json:"instant"`
	Lookback                             int64       `json:"lookback"`
	Offset                               int64       `json:"offset"`
	Timestamp                            *int64      `json:"timestamp,omitempty"`
	ReturnSampleTimestamps               bool        `json:"return_sample_timestamps"`
	ReturnSampleTimestampsPreserveHistos bool        `json:"return_sample_timestamps_preserve_histograms"`
	Smoothed                             bool        `json:"smoothed"`
	MemoryLimit                          uint64      `json:"memory_limit,omitempty"`
}

type w42SeriesData struct {
	Floats     []w42Value `json:"floats"`
	Histograms []w42Value `json:"histograms"`
}

type w42TrackerResult struct {
	Peak     uint64   `json:"peak"`
	Current  uint64   `json:"current"`
	BySource []uint64 `json:"by_source"`
}

type w42InstantResult struct {
	Series   []w42SeriesData `json:"series"`
	Err      string          `json:"err,omitempty"`
	Peak     uint64          `json:"peak"`
	Current  uint64          `json:"current"`
	BySource []uint64        `json:"by_source"`
	Warnings []string        `json:"warnings"`
	Infos    []string        `json:"infos"`
}

func w42TrackerSnapshot(t *limiter.MemoryConsumptionTracker) w42TrackerResult {
	by := make([]uint64, int(limiter.BinaryOperationOutputSeries)+1)
	for i := range by {
		by[i] = t.CurrentEstimatedMemoryConsumptionBytesBySource(limiter.MemoryConsumptionSource(i))
	}
	return w42TrackerResult{
		Peak:     t.PeakEstimatedMemoryConsumptionBytes(),
		Current:  t.CurrentEstimatedMemoryConsumptionBytes(),
		BySource: by,
	}
}

func w42Queryable(seriesIn []w42Series) storage.Queryable {
	seriesList := make([]storage.Series, 0, len(seriesIn))
	for _, s := range seriesIn {
		seriesList = append(seriesList, w42ConcreteSeries(s.Labels, s.Samples, s.Histograms))
	}
	return &storage.MockQueryable{MockQuerier: &storage.MockQuerier{
		SelectMockFunction: func(bool, *storage.SelectHints, ...*labels.Matcher) storage.SeriesSet {
			return mimirseries.NewConcreteSeriesSetFromUnsortedSeries(seriesList)
		},
	}}
}

func w42Matchers() types.Matchers {
	return types.Matchers{{Type: labels.MatchEqual, Name: labels.MetricName, Value: "metric"}}
}

func w42TimeRange(start, end, interval int64, instant bool) types.QueryTimeRange {
	if instant {
		return types.QueryTimeRange{StartT: start, EndT: start, IntervalMilliseconds: 1, StepCount: 1, IsInstant: true}
	}
	stepCount := int((end-start)/interval) + 1
	if start > end {
		stepCount = 0
	}
	return types.QueryTimeRange{StartT: start, EndT: end, IntervalMilliseconds: interval, StepCount: stepCount}
}

func w42Selector(queryable storage.Queryable, c w42InstantCase, tracker *limiter.MemoryConsumptionTracker) *selectors.Selector {
	return &selectors.Selector{
		Queryable:                queryable,
		TimeRange:                w42TimeRange(c.StartT, c.EndT, c.Interval, c.Instant),
		Timestamp:                c.Timestamp,
		Offset:                   c.Offset,
		Matchers:                 w42Matchers(),
		LookbackDelta:            time.Duration(c.Lookback) * time.Millisecond,
		Smoothed:                 c.Smoothed,
		MemoryConsumptionTracker: tracker,
	}
}

func w42InstantRun(ctx context.Context, c w42InstantCase, limit uint64) w42InstantResult {
	tracker := limiter.NewMemoryConsumptionTracker(ctx, limit, nil, "")
	queryable := w42Queryable(c.Series)
	sel := w42Selector(queryable, c, tracker)
	op := selectors.NewInstantVectorSelector(sel, tracker, c.ReturnSampleTimestamps, c.ReturnSampleTimestampsPreserveHistos, 0)
	res := w42InstantResult{Series: []w42SeriesData{}, Warnings: []string{}, Infos: []string{}}
	defer op.Close()
	if err := op.Prepare(ctx, &types.PrepareParams{}); err != nil {
		res.Err = err.Error()
		return res
	}
	metadata, err := op.SeriesMetadata(ctx, nil)
	if err != nil {
		res.Err = err.Error()
		return res
	}
	for range metadata {
		data, err := op.NextSeries(ctx)
		if err != nil {
			res.Err = err.Error()
			return res
		}
		sd := w42SeriesData{Floats: []w42Value{}, Histograms: []w42Value{}}
		for _, p := range data.Floats {
			sd.Floats = append(sd.Floats, w42Value{VT: int(chunkenc.ValFloat), T: p.T, VBits: w42Bits(p.F)})
		}
		for _, p := range data.Histograms {
			h := w42HistFromFloat(p.T, 0, p.H)
			sd.Histograms = append(sd.Histograms, w42Value{VT: int(chunkenc.ValFloatHistogram), T: p.T, Hist: h})
		}
		res.Series = append(res.Series, sd)
	}
	snap := w42TrackerSnapshot(tracker)
	res.Peak, res.Current, res.BySource = snap.Peak, snap.Current, snap.BySource
	_, annos, err := op.Finalize(ctx)
	if err != nil {
		res.Err = err.Error()
		return res
	}
	res.Warnings, res.Infos = annos.AsStrings("", 0, 0)
	sort.Strings(res.Warnings)
	sort.Strings(res.Infos)
	return res
}

func cmdW42InstantVectorSelector(input []byte) (*struct {
	Results []w42InstantResult `json:"results"`
}, error) {
	var in struct {
		Cases []w42InstantCase `json:"cases"`
	}
	if err := json.Unmarshal(input, &in); err != nil {
		return nil, err
	}
	ctx := context.Background()
	out := &struct {
		Results []w42InstantResult `json:"results"`
	}{Results: make([]w42InstantResult, 0, len(in.Cases))}
	for _, c := range in.Cases {
		out.Results = append(out.Results, w42InstantRun(ctx, c, c.MemoryLimit))
	}
	return out, nil
}

type w42RangeCase struct {
	Name         string      `json:"name"`
	Series       []w42Series `json:"series"`
	StartT       int64       `json:"start_t"`
	EndT         int64       `json:"end_t"`
	Interval     int64       `json:"interval"`
	Instant      bool        `json:"instant"`
	Range        int64       `json:"range"`
	Lookback     int64       `json:"lookback"`
	Offset       int64       `json:"offset"`
	Timestamp    *int64      `json:"timestamp,omitempty"`
	Func         string      `json:"func"`
	Smoothed     bool        `json:"smoothed"`
	Anchored     bool        `json:"anchored"`
	CounterAware bool        `json:"counter_aware"`
	Bisect       bool        `json:"bisect,omitempty"`
}

type w42LimitRun struct {
	Limit    uint64   `json:"limit"`
	OK       bool     `json:"ok"`
	Err      string   `json:"err,omitempty"`
	Rejected float64  `json:"rejected"`
	Peak     uint64   `json:"peak"`
	Current  uint64   `json:"current"`
	BySource []uint64 `json:"by_source"`
}

type w42RangeResult struct {
	Series   []w42SeriesData `json:"series"`
	Err      string          `json:"err,omitempty"`
	Rejected float64         `json:"rejected"`
	Peak     uint64          `json:"peak"`
	Current  uint64          `json:"current"`
	BySource []uint64        `json:"by_source"`
	Warnings []string        `json:"warnings"`
	Infos    []string        `json:"infos"`
	Limits   []w42LimitRun   `json:"limits,omitempty"`
}

func w42RangeDefinition(name string) (functions.FunctionOverRangeVectorDefinition, error) {
	switch name {
	case "rate":
		return functions.Rate, nil
	case "increase":
		return functions.Increase, nil
	case "delta":
		return functions.Delta, nil
	case "count_over_time":
		return functions.CountOverTime, nil
	case "sum_over_time":
		return functions.SumOverTime, nil
	case "avg_over_time":
		return functions.AvgOverTime, nil
	case "min_over_time":
		return functions.MinOverTime, nil
	case "max_over_time":
		return functions.MaxOverTime, nil
	default:
		return functions.FunctionOverRangeVectorDefinition{}, errors.New("unknown function " + name)
	}
}

func w42RangeRun(ctx context.Context, c w42RangeCase, limit uint64, keepData bool) (res w42RangeResult) {
	rejections := prometheus.NewCounter(prometheus.CounterOpts{Name: "w42_oracle_rejections_total"})
	tracker := limiter.NewMemoryConsumptionTracker(ctx, limit, rejections, "w42-oracle")
	defer func() { res.Rejected = testutil.ToFloat64(rejections) }()
	sel := &selectors.Selector{
		Queryable:                w42Queryable(c.Series),
		TimeRange:                w42TimeRange(c.StartT, c.EndT, c.Interval, c.Instant),
		Timestamp:                c.Timestamp,
		Offset:                   c.Offset,
		Matchers:                 w42Matchers(),
		LookbackDelta:            time.Duration(c.Lookback) * time.Millisecond,
		Range:                    time.Duration(c.Range) * time.Millisecond,
		Smoothed:                 c.Smoothed,
		Anchored:                 c.Anchored,
		CounterAware:             c.CounterAware,
		MemoryConsumptionTracker: tracker,
	}
	inner := selectors.NewRangeVectorSelector(sel, tracker, 0)
	def, err := w42RangeDefinition(c.Func)
	if err != nil {
		return w42RangeResult{Err: err.Error()}
	}
	op := functions.NewFunctionOverRangeVector(inner, nil, tracker, def, inner.ExpressionPosition(), sel.TimeRange, false)
	res = w42RangeResult{Series: []w42SeriesData{}, Warnings: []string{}, Infos: []string{}}
	defer op.Close()
	if err := op.Prepare(ctx, &types.PrepareParams{}); err != nil {
		res.Err = err.Error()
		return res
	}
	metadata, err := op.SeriesMetadata(ctx, nil)
	if err != nil {
		res.Err = err.Error()
		return res
	}
	for range metadata {
		data, err := op.NextSeries(ctx)
		if err != nil {
			res.Err = err.Error()
			snap := w42TrackerSnapshot(tracker)
			res.Peak, res.Current, res.BySource = snap.Peak, snap.Current, snap.BySource
			return res
		}
		if keepData {
			sd := w42SeriesData{Floats: []w42Value{}, Histograms: []w42Value{}}
			for _, p := range data.Floats {
				sd.Floats = append(sd.Floats, w42Value{VT: int(chunkenc.ValFloat), T: p.T, VBits: w42Bits(p.F)})
			}
			for _, p := range data.Histograms {
				h := w42HistFromFloat(p.T, 0, p.H)
				sd.Histograms = append(sd.Histograms, w42Value{VT: int(chunkenc.ValFloatHistogram), T: p.T, Hist: h})
			}
			res.Series = append(res.Series, sd)
		}
	}
	snap := w42TrackerSnapshot(tracker)
	res.Peak, res.Current, res.BySource = snap.Peak, snap.Current, snap.BySource
	_, annos, err := op.Finalize(ctx)
	if err != nil {
		res.Err = err.Error()
		return res
	}
	res.Warnings, res.Infos = annos.AsStrings("", 0, 0)
	sort.Strings(res.Warnings)
	sort.Strings(res.Infos)
	return res
}

func cmdW42RangeVectorFunction(input []byte) (*struct {
	Results []w42RangeResult `json:"results"`
}, error) {
	var in struct {
		Cases []w42RangeCase `json:"cases"`
	}
	if err := json.Unmarshal(input, &in); err != nil {
		return nil, err
	}
	ctx := context.Background()
	out := &struct {
		Results []w42RangeResult `json:"results"`
	}{Results: make([]w42RangeResult, 0, len(in.Cases))}
	for _, c := range in.Cases {
		res := w42RangeRun(ctx, c, 0, true)
		if c.Bisect && res.Err == "" {
			peak := res.Peak
			limits := []uint64{peak}
			if peak > 0 {
				limits = append(limits, peak-1)
			}
			for _, limit := range limits {
				run := w42RangeRun(ctx, c, limit, false)
				res.Limits = append(res.Limits, w42LimitRun{
					Limit: limit, OK: run.Err == "", Err: run.Err, Rejected: run.Rejected,
					Peak: run.Peak, Current: run.Current, BySource: run.BySource,
				})
			}
		}
		out.Results = append(out.Results, res)
	}
	return out, nil
}
