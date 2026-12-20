// SPDX-License-Identifier: AGPL-3.0-only
// W9-C1 Tier-1 Go oracle: Mimir storage/chunk prometheusChunkIterator.FindAtOrAfter parity.
//
// Upstream references:
// - pkg/storage/chunk/prometheus_chunk.go
// - vendor/github.com/prometheus/prometheus/tsdb/chunkenc/{xor,xor2,histogram,float_histogram}.go

package main

import (
	"encoding/base64"
	"encoding/json"
	"math"

	"github.com/grafana/mimir/pkg/storage/chunk"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
)

func init() {
	extraCommands["prom-chunk-find"] = cmdPromChunkFind
}

type w9PromFindOp struct {
	Op string `json:"op"`
	T  int64  `json:"t,omitempty"`
}

type w9PromFindCase struct {
	Encoding string         `json:"encoding"`
	RawB64   string         `json:"raw_b64"`
	Ops      []w9PromFindOp `json:"ops"`
}

type w9PromFindOpResult struct {
	VT              int     `json:"vt"`
	HasErr          bool    `json:"has_err"`
	Err             string  `json:"err,omitempty"`
	SampleT         int64   `json:"sample_t,omitempty"`
	VBits           uint64  `json:"v_bits,omitempty"`
	HistCount       uint64  `json:"hist_count,omitempty"`
	HistSumBits     uint64  `json:"hist_sum_bits,omitempty"`
	FHistCountBits  uint64  `json:"fhist_count_bits,omitempty"`
	FHistSumBits    uint64  `json:"fhist_sum_bits,omitempty"`
	PositiveBuckets []int64 `json:"positive_buckets,omitempty"`
}

type w9PromFindCaseResult struct {
	Ops []w9PromFindOpResult `json:"ops"`
}

func cmdPromChunkFind(input []byte) (any, error) {
	var in struct {
		Cases []w9PromFindCase `json:"cases"`
	}
	if err := json.Unmarshal(input, &in); err != nil {
		return nil, err
	}

	out := struct {
		Results []w9PromFindCaseResult `json:"results"`
	}{Results: make([]w9PromFindCaseResult, 0, len(in.Cases))}

	for _, c := range in.Cases {
		storageEnc, err := w42StorageEncoding(c.Encoding)
		if err != nil {
			return nil, err
		}
		raw, err := base64.StdEncoding.DecodeString(c.RawB64)
		if err != nil {
			return nil, err
		}
		wrapped, err := chunk.NewForEncoding(storageEnc)
		if err != nil {
			return nil, err
		}
		if err := wrapped.UnmarshalFromBuf(raw); err != nil {
			return nil, err
		}

		it := wrapped.NewIterator(nil)
		opsOut := make([]w9PromFindOpResult, 0, len(c.Ops))
		for _, op := range c.Ops {
			var vt chunkenc.ValueType
			switch op.Op {
			case "scan":
				vt = it.Scan()
			case "find_at_or_after":
				vt = it.FindAtOrAfter(model.Time(op.T))
			}

			res := w9PromFindOpResult{VT: int(vt)}
			if err := it.Err(); err != nil {
				res.HasErr = true
				res.Err = err.Error()
			}
			switch vt {
			case chunkenc.ValFloat:
				sp := it.Value()
				res.SampleT = int64(sp.Timestamp)
				res.VBits = math.Float64bits(float64(sp.Value))
			case chunkenc.ValHistogram:
				t, h := it.AtHistogram(nil)
				res.SampleT = t
				res.HistCount = h.Count
				res.HistSumBits = math.Float64bits(h.Sum)
				res.PositiveBuckets = append([]int64(nil), h.PositiveBuckets...)
			case chunkenc.ValFloatHistogram:
				t, fh := it.AtFloatHistogram(nil)
				res.SampleT = t
				res.FHistCountBits = math.Float64bits(fh.Count)
				res.FHistSumBits = math.Float64bits(fh.Sum)
			}
			opsOut = append(opsOut, res)
		}
		out.Results = append(out.Results, w9PromFindCaseResult{Ops: opsOut})
	}

	return out, nil
}
