// SPDX-License-Identifier: AGPL-3.0-only

// Generates crates/mimir-querier/tests/fixtures/go_batch_merge/corpus.json from the real upstream
// batch iterators. To regenerate, copy this file next to .ref/mimir/pkg/querier/batch/merge.go and run
//
//	BATCH_MERGE_CORPUS_OUT=$PWD/crates/mimir-querier/tests/fixtures/go_batch_merge/corpus.json \
//	  go -C .ref/mimir test -mod=vendor ./pkg/querier/batch -run TestGenerateRustBatchMergeCorpus
//
// then delete the copied file again.

package batch

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"math"
	"math/rand"
	"os"
	"testing"

	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/storage/chunk"
)

type corpusChunk struct {
	Enc     uint8  `json:"enc"`
	From    int64  `json:"from"`
	Through int64  `json:"through"`
	Data    string `json:"data"`
}

type corpusOp struct {
	Seek bool  `json:"seek"`
	T    int64 `json:"t"`
	Rel  bool  `json:"-"`
}

type corpusObs struct {
	VT      int      `json:"vt"`
	T       int64    `json:"t"`
	V       uint64   `json:"v"`
	Count   uint64   `json:"count"`
	Sum     uint64   `json:"sum"`
	Hint    int      `json:"hint"`
	Buckets []uint64 `json:"buckets"`
}

type corpusScenario struct {
	Name   string        `json:"name"`
	Chunks []corpusChunk `json:"chunks"`
	Ops    []corpusOp    `json:"ops"`
	Expect []corpusObs   `json:"expect"`
	Err    bool          `json:"err"`
}

var corpusFloatPalette = []uint64{
	math.Float64bits(1), math.Float64bits(2), math.Float64bits(3), 0x7ff0000000000002, 0x7ff8000000000001,
	math.Float64bits(math.Copysign(0, -1)), math.Float64bits(0), math.Float64bits(math.Inf(1)),
	math.Float64bits(math.Inf(-1)), math.Float64bits(0.5),
}

const corpusStale = uint64(0x7ff0000000000002)

type corpusSrcSample struct {
	t     int64
	bits  uint64
	count int
}

func corpusMarshal(t *testing.T, c chunk.EncodedChunk) string {
	var buf bytes.Buffer
	require.NoError(t, c.Marshal(&buf))
	return hex.EncodeToString(buf.Bytes())
}

func corpusHist(hint histogram.CounterResetHint, zero, c0, c1 uint64, sum float64) *histogram.Histogram {
	return &histogram.Histogram{
		CounterResetHint: hint,
		ZeroThreshold:    0.001,
		ZeroCount:        zero,
		Count:            zero + c0 + c1,
		Sum:              sum,
		PositiveSpans:    []histogram.Span{{Offset: 0, Length: 2}},
		PositiveBuckets:  []int64{int64(c0), int64(c1) - int64(c0)},
	}
}

func corpusFloatHist(hint histogram.CounterResetHint, zero, c0, c1 float64, sum float64) *histogram.FloatHistogram {
	return &histogram.FloatHistogram{
		CounterResetHint: hint,
		ZeroThreshold:    0.001,
		ZeroCount:        zero,
		Count:            zero + c0 + c1,
		Sum:              sum,
		PositiveSpans:    []histogram.Span{{Offset: 0, Length: 2}},
		PositiveBuckets:  []float64{c0, c1},
	}
}

func corpusXorChunk(t *testing.T, samples []corpusSrcSample) corpusChunk {
	c, err := chunk.NewForEncoding(chunk.PrometheusXorChunk)
	require.NoError(t, err)
	for _, s := range samples {
		npc, err := c.Add(model.SamplePair{Timestamp: model.Time(s.t), Value: model.SampleValue(math.Float64frombits(s.bits))})
		require.NoError(t, err)
		require.Nil(t, npc)
	}
	return corpusChunk{Enc: uint8(chunk.PrometheusXorChunk), From: samples[0].t, Through: samples[len(samples)-1].t, Data: corpusMarshal(t, c)}
}

func corpusHistChunk(t *testing.T, r *rand.Rand, ts []int64, float bool) corpusChunk {
	enc := chunk.PrometheusHistogramChunk
	if float {
		enc = chunk.PrometheusFloatHistogramChunk
	}
	c, err := chunk.NewForEncoding(enc)
	require.NoError(t, err)
	hints := []histogram.CounterResetHint{histogram.UnknownCounterReset, histogram.CounterReset, histogram.NotCounterReset, histogram.GaugeType}
	hint := hints[r.Intn(len(hints))]
	zero, c0, c1 := uint64(r.Intn(3)), uint64(1+r.Intn(5)), uint64(1+r.Intn(5))
	for i, tt := range ts {
		sum := float64(r.Intn(4))
		sampleHint := histogram.UnknownCounterReset
		if i == 0 || hint == histogram.GaugeType {
			sampleHint = hint
		}
		var npc chunk.EncodedChunk
		if float {
			npc, err = c.AddFloatHistogram(tt, corpusFloatHist(sampleHint, float64(zero), float64(c0), float64(c1), sum))
		} else {
			npc, err = c.AddHistogram(tt, corpusHist(sampleHint, zero, c0, c1, sum))
		}
		require.NoError(t, err)
		require.Nil(t, npc)
		c0 += uint64(r.Intn(3))
		c1 += uint64(r.Intn(3))
	}
	return corpusChunk{Enc: uint8(enc), From: ts[0], Through: ts[len(ts)-1], Data: corpusMarshal(t, c)}
}

func corpusToChunks(t *testing.T, cs []corpusChunk) []chunk.Chunk {
	out := make([]chunk.Chunk, 0, len(cs))
	for _, cc := range cs {
		c, err := chunk.NewForEncoding(chunk.Encoding(cc.Enc))
		require.NoError(t, err)
		raw, err := hex.DecodeString(cc.Data)
		require.NoError(t, err)
		require.NoError(t, c.UnmarshalFromBuf(raw))
		out = append(out, chunk.NewChunk(labels.EmptyLabels(), c, model.Time(cc.From), model.Time(cc.Through)))
	}
	return out
}

func corpusObserve(it chunkenc.Iterator, vt chunkenc.ValueType) corpusObs {
	obs := corpusObs{VT: int(vt)}
	switch vt {
	case chunkenc.ValFloat:
		ts, v := it.At()
		obs.T, obs.V = ts, math.Float64bits(v)
	case chunkenc.ValHistogram:
		ts, h := it.AtHistogram(nil)
		obs.T, obs.Count, obs.Sum, obs.Hint = ts, h.Count, math.Float64bits(h.Sum), int(h.CounterResetHint)
		for _, b := range h.PositiveBuckets {
			obs.Buckets = append(obs.Buckets, uint64(b))
		}
	case chunkenc.ValFloatHistogram:
		ts, h := it.AtFloatHistogram(nil)
		obs.T, obs.Count, obs.Sum, obs.Hint = ts, math.Float64bits(h.Count), math.Float64bits(h.Sum), int(h.CounterResetHint)
		for _, b := range h.PositiveBuckets {
			obs.Buckets = append(obs.Buckets, math.Float64bits(b))
		}
	}
	return obs
}

func corpusRun(t *testing.T, sc *corpusScenario) {
	it := NewChunkMergeIterator(nil, labels.EmptyLabels(), corpusToChunks(t, sc.Chunks))
	lastT := int64(-1)
	for i := range sc.Ops {
		op := &sc.Ops[i]
		var vt chunkenc.ValueType
		if op.Seek {
			if op.Rel {
				op.T += lastT
			}
			vt = it.Seek(op.T)
		} else {
			vt = it.Next()
		}
		obs := corpusObserve(it, vt)
		sc.Expect = append(sc.Expect, obs)
		if vt == chunkenc.ValNone {
			sc.Ops = sc.Ops[:i+1]
			break
		}
		lastT = obs.T
	}
	sc.Err = it.Err() != nil
}

func TestGenerateRustBatchMergeCorpus(t *testing.T) {
	out := os.Getenv("BATCH_MERGE_CORPUS_OUT")
	if out == "" {
		t.Skip("BATCH_MERGE_CORPUS_OUT not set")
	}
	var scenarios []corpusScenario
	add := func(name string, chunks []corpusChunk, ops []corpusOp) {
		sc := corpusScenario{Name: name, Chunks: chunks, Ops: ops}
		corpusRun(t, &sc)
		scenarios = append(scenarios, sc)
	}
	nexts := func(n int) []corpusOp { return make([]corpusOp, n) }
	f := func(ts int64, bits uint64) corpusSrcSample { return corpusSrcSample{t: ts, bits: bits} }
	zero := math.Float64bits(0)
	two := math.Float64bits(2)

	// Astra PR #104 counterexamples.
	add("astra-repeated-next-adaptive-batch", []corpusChunk{
		corpusXorChunk(t, []corpusSrcSample{f(0, zero), f(1, zero), f(2, zero), f(4, two)}),
		corpusXorChunk(t, []corpusSrcSample{f(0, zero), f(1, zero), f(3, zero), f(4, corpusStale)}),
	}, nexts(8))
	seekMixed := func(histAt int64) []corpusChunk {
		return []corpusChunk{
			corpusXorChunk(t, []corpusSrcSample{f(0, zero), f(4, two)}),
			corpusXorChunk(t, []corpusSrcSample{f(1, zero), f(4, corpusStale)}),
			corpusHistChunk(t, rand.New(rand.NewSource(1)), []int64{histAt}, false),
		}
	}
	add("astra-mixed-first-seek", seekMixed(8), []corpusOp{{Seek: true, T: 4}, {}, {}})
	add("astra-float-only-first-seek", seekMixed(8)[:2], []corpusOp{{Seek: true, T: 4}, {}})
	var singles []corpusChunk
	for ts := int64(62); ts >= 1; ts-- {
		singles = append(singles, corpusXorChunk(t, []corpusSrcSample{f(ts, zero)}))
	}
	singles = append(singles, corpusXorChunk(t, []corpusSrcSample{f(0, two)}), corpusXorChunk(t, []corpusSrcSample{f(0, corpusStale)}))
	add("astra-equal-start-pdqsort-64", singles, nexts(3))
	hc := func(counts []uint64, ts []int64) corpusChunk {
		c, err := chunk.NewForEncoding(chunk.PrometheusHistogramChunk)
		require.NoError(t, err)
		for i, tt := range ts {
			npc, err := c.AddHistogram(tt, corpusHist(histogram.UnknownCounterReset, 0, counts[i], 1, float64(counts[i])))
			require.NoError(t, err)
			require.Nil(t, npc)
		}
		return corpusChunk{Enc: uint8(chunk.PrometheusHistogramChunk), From: ts[0], Through: ts[len(ts)-1], Data: corpusMarshal(t, c)}
	}
	add("astra-histogram-hint-provisional-switch", []corpusChunk{hc([]uint64{5, 10}, []int64{0, 10}), hc([]uint64{1, 2}, []int64{0, 10})}, nexts(4))

	r := rand.New(rand.NewSource(0x6d696d6972))
	for i := 0; i < 200; i++ {
		kind := i % 4
		numSources := 2 + r.Intn(5)
		if r.Intn(16) == 0 {
			numSources = 13 + r.Intn(24)
		}
		var chunks []corpusChunk
		for s := 0; s < numSources; s++ {
			ts := int64(r.Intn(10))
			numChunks := 1 + r.Intn(3)
			for c := 0; c < numChunks; c++ {
				n := 1 + r.Intn(7)
				if numSources > 12 {
					n = 1 + r.Intn(2)
				}
				tss := make([]int64, n)
				for k := range tss {
					ts += 1 + int64(r.Intn(3))
					tss[k] = ts
				}
				typ := kind
				if kind == 3 {
					typ = r.Intn(3)
				}
				switch typ {
				case 0:
					samples := make([]corpusSrcSample, n)
					for k := range samples {
						samples[k] = corpusSrcSample{t: tss[k], bits: corpusFloatPalette[r.Intn(len(corpusFloatPalette))]}
					}
					chunks = append(chunks, corpusXorChunk(t, samples))
				case 1:
					chunks = append(chunks, corpusHistChunk(t, r, tss, false))
				default:
					chunks = append(chunks, corpusHistChunk(t, r, tss, true))
				}
			}
		}
		r.Shuffle(len(chunks), func(a, b int) { chunks[a], chunks[b] = chunks[b], chunks[a] })
		if r.Intn(2) == 0 {
			// Keep many scenarios in time order so equal starts keep their relative input order.
			for a := 1; a < len(chunks); a++ {
				for b := a; b > 0 && chunks[b].From < chunks[b-1].From; b-- {
					chunks[b], chunks[b-1] = chunks[b-1], chunks[b]
				}
			}
		}
		var ops []corpusOp
		for k := 0; k < 40; k++ {
			if r.Intn(4) == 0 {
				ops = append(ops, corpusOp{Seek: true, T: int64(r.Intn(8)), Rel: true})
			} else {
				ops = append(ops, corpusOp{})
			}
		}
		add("random", chunks, ops)
	}

	raw, err := json.Marshal(scenarios)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(out, raw, 0o644))
}
