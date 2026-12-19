// SPDX-License-Identifier: AGPL-3.0-only
// W8D Tier-1 Go oracle: native-histogram math and rate delta.
//
// Upstream references:
// - vendor/github.com/prometheus/prometheus/model/histogram/{histogram,float_histogram,generic}.go
// - pkg/streamingpromql/operators/functions/{rate_increase,range_vectors}.go

package main

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math"

	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser/posrange"
	"github.com/prometheus/prometheus/tsdb/chunkenc"

	"github.com/grafana/mimir/pkg/streamingpromql/operators/functions"
	"github.com/grafana/mimir/pkg/streamingpromql/types"
)

type w8dCase struct {
	Op         string    `json:"op"`
	A          *w42Hist  `json:"a,omitempty"`
	B          *w42Hist  `json:"b,omitempty"`
	Schema     int32     `json:"schema,omitempty"`
	FactorBits uint64    `json:"factor_bits,omitempty"`
	Points     []w42Hist `json:"points,omitempty"`
	Split      int       `json:"split,omitempty"`
	RangeStart int64     `json:"range_start,omitempty"`
	RangeEnd   int64     `json:"range_end,omitempty"`
	IsCounter  bool      `json:"is_counter,omitempty"`
	IsRate     bool      `json:"is_rate,omitempty"`
}

type w8dResult struct {
	Hist            *w42Hist  `json:"hist,omitempty"`
	Reset           bool      `json:"reset,omitempty"`
	Collision       bool      `json:"counter_reset_collision,omitempty"`
	Reconciled      bool      `json:"nhcb_bounds_reconciled,omitempty"`
	FirstT          int64     `json:"first_t,omitempty"`
	LastT           int64     `json:"last_t,omitempty"`
	Delta           *w42Hist  `json:"delta,omitempty"`
	FPHistCountBits uint64    `json:"fp_hist_count_bits,omitempty"`
	Annotations     []string  `json:"annotations"`
	HistNil         []w42Hist `json:"hist_nil,omitempty"`
	HistInto        []w42Hist `json:"hist_into,omitempty"`
	BytesB64        string    `json:"bytes_b64,omitempty"`
	Err             string    `json:"err,omitempty"`
}

func w8dErr(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func w8dOp(c w8dCase) (res w8dResult) {
	res.Annotations = []string{}
	defer func() {
		if r := recover(); r != nil {
			res.Err = fmt.Sprintf("panic: %v", r)
		}
	}()
	switch c.Op {
	case "add", "sub":
		a := c.A.floatHistogram()
		b := c.B.floatHistogram()
		var collision, reconciled bool
		var err error
		if c.Op == "add" {
			_, collision, reconciled, err = a.Add(b)
		} else {
			_, collision, reconciled, err = a.Sub(b)
		}
		res.Hist = w42HistFromFloat(0, 0, a)
		res.Collision = collision
		res.Reconciled = reconciled
		res.Err = w8dErr(err)
	case "detect_reset":
		res.Reset = c.A.floatHistogram().DetectReset(c.B.floatHistogram())
	case "to_float":
		res.Hist = w42HistFromFloat(0, 0, c.A.intHistogram().ToFloat(nil))
	case "copy_to_schema":
		h, err := c.A.floatHistogram().CopyToSchema(c.Schema)
		res.Hist = w42HistFromFloat(0, 0, h)
		res.Err = w8dErr(err)
	case "compact":
		h := c.A.floatHistogram()
		h.Compact(0)
		res.Hist = w42HistFromFloat(0, 0, h)
	case "mul":
		h := c.A.floatHistogram()
		h.Mul(math.Float64frombits(c.FactorBits))
		res.Hist = w42HistFromFloat(0, 0, h)
	case "chunk_to_float":
		pc, err := chunkenc.NewEmptyChunk(chunkenc.EncHistogram)
		if err != nil {
			res.Err = w8dErr(err)
			return res
		}
		app, err := pc.Appender()
		if err != nil {
			res.Err = w8dErr(err)
			return res
		}
		var prev chunkenc.Appender
		for i := range c.Points {
			h := c.Points[i].intHistogram()
			newChunk, _, next, err := app.AppendHistogram(prev, c.Points[i].ST, c.Points[i].T, h, true)
			if err != nil {
				res.Err = w8dErr(err)
				return res
			}
			if newChunk != nil {
				res.Err = "histogram did not fit in one chunk"
				return res
			}
			prev, app = app, next
		}
		pc.Compact()
		it := pc.Iterator(nil)
		reused := &histogram.FloatHistogram{}
		for vt := it.Next(); vt != chunkenc.ValNone; vt = it.Next() {
			t, nilH := it.AtFloatHistogram(nil)
			res.HistNil = append(res.HistNil, *w42HistFromFloat(t, 0, nilH))
			t, intoH := it.AtFloatHistogram(reused)
			res.HistInto = append(res.HistInto, *w42HistFromFloat(t, 0, intoH))
		}
		res.BytesB64 = base64.StdEncoding.EncodeToString(pc.Bytes())
		res.Err = w8dErr(it.Err())
	case "delta", "rate":
		points := make([]promql.HPoint, len(c.Points))
		for i := range c.Points {
			h := c.Points[i].floatHistogram()
			points[i] = promql.HPoint{T: c.Points[i].T, H: h}
		}
		split := c.Split
		if split < 1 {
			split = 1
		}
		if split > len(points) {
			split = len(points)
		}
		head, tail := points[:split], points[split:]
		emit := func(g types.AnnotationGenerator) {
			res.Annotations = append(res.Annotations, g("metric", posrange.PositionRange{}).Error())
		}
		first, last, delta, fp, err := functions.CalculateHistogramDelta(head, tail, emit)
		if err != nil {
			res.Err = w8dErr(err)
			return res
		}
		res.FirstT = first.T
		res.LastT = last.T
		res.Delta = w42HistFromFloat(0, 0, delta)
		res.FPHistCountBits = w42Bits(fp)
		res.Hist = w42HistFromFloat(0, 0, first.H)
		if c.Op == "rate" {
			rated := functions.CalculateHistogramRate(c.IsCounter, c.IsRate, c.RangeStart, c.RangeEnd,
				float64(c.RangeEnd-c.RangeStart)/1000, first, last, delta, len(points), fp)
			res.Delta = w42HistFromFloat(0, 0, rated)
		}
	default:
		res.Err = "unknown op " + c.Op
	}
	return res
}

func cmdW8DHistMath(input []byte) (any, error) {
	var in struct {
		Cases []w8dCase `json:"cases"`
	}
	if err := json.Unmarshal(input, &in); err != nil {
		return nil, err
	}
	out := struct {
		Results []w8dResult `json:"results"`
	}{Results: make([]w8dResult, 0, len(in.Cases))}
	for _, c := range in.Cases {
		out.Results = append(out.Results, w8dOp(c))
	}
	return out, nil
}
