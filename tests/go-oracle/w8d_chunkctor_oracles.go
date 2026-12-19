// SPDX-License-Identifier: AGPL-3.0-only
// W8-ChunkCtor oracle: Go's slices.SortFunc ordering and the real
// blockStreamingQuerierSeries.Iterator construction/merge path.
//
// Upstream references:
// - pkg/querier/block_streaming.go (blockStreamingQuerierSeries.Iterator)
// - pkg/querier/block.go (newBlockQuerierSeriesIterator)
// - pkg/querier/batch/batch.go (NewChunkMergeIterator)

package main

import (
	"cmp"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"slices"

	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/tsdb/chunkenc"

	"github.com/grafana/mimir/pkg/querier/batch"
	"github.com/grafana/mimir/pkg/storage/chunk"
	"github.com/grafana/mimir/pkg/storage/series"
	"github.com/grafana/mimir/pkg/storegateway/storepb"
)

type w8dMinTime struct {
	min int64
	idx int
}

type w8dSortFuncResult struct {
	Indices []int `json:"indices"`
}

func cmdW8DSortFuncMinTime(input []byte) (any, error) {
	var in struct {
		MinTimes []int64 `json:"min_times"`
	}
	if err := json.Unmarshal(input, &in); err != nil {
		return nil, err
	}
	items := make([]w8dMinTime, len(in.MinTimes))
	for i, min := range in.MinTimes {
		items[i] = w8dMinTime{min: min, idx: i}
	}
	slices.SortFunc(items, func(a, b w8dMinTime) int {
		return cmp.Compare(a.min, b.min)
	})
	out := &w8dSortFuncResult{Indices: make([]int, len(items))}
	for i, item := range items {
		out.Indices[i] = item.idx
	}
	return out, nil
}

type w8dSortFuncBatchCase struct {
	MinTimes []int64 `json:"min_times"`
}

type w8dSortFuncBatchResult struct {
	Results []w8dSortFuncResult `json:"results"`
}

func cmdW8DSortFuncMinTimeBatch(input []byte) (any, error) {
	var in struct {
		Cases []w8dSortFuncBatchCase `json:"cases"`
	}
	if err := json.Unmarshal(input, &in); err != nil {
		return nil, err
	}
	out := &w8dSortFuncBatchResult{Results: make([]w8dSortFuncResult, 0, len(in.Cases))}
	for _, c := range in.Cases {
		raw, err := json.Marshal(struct {
			MinTimes []int64 `json:"min_times"`
		}{MinTimes: c.MinTimes})
		if err != nil {
			return nil, err
		}
		one, err := cmdW8DSortFuncMinTime(raw)
		if err != nil {
			return nil, err
		}
		out.Results = append(out.Results, *(one.(*w8dSortFuncResult)))
	}
	return out, nil
}

type w8dAggrChunk struct {
	MinTime int64  `json:"min_time"`
	MaxTime int64  `json:"max_time"`
	RawType int32  `json:"raw_type"`
	RawB64  string `json:"raw_b64"`
}

type w8dBlockStreamingCase struct {
	Labels []LabelJSON    `json:"labels"`
	Chunks []w8dAggrChunk `json:"chunks"`
	Ops    []w42Op        `json:"ops"`
}

type w8dBlockStreamingResult struct {
	Results []w42BatchResult `json:"results"`
}

func w8dNewBlockStreamingIterator(lbls labels.Labels, allChunks []storepb.AggrChunk) chunkenc.Iterator {
	// Copy of blockStreamingQuerierSeries.Iterator's body from
	// pkg/querier/block_streaming.go at the pinned upstream ref: sort by MinTime
	// with slices.SortFunc, then call newBlockQuerierSeriesIterator.
	slices.SortFunc(allChunks, func(a, b storepb.AggrChunk) int {
		return cmp.Compare(a.MinTime, b.MinTime)
	})
	return w8dNewBlockQuerierSeriesIterator(lbls, allChunks)
}

func w8dNewBlockQuerierSeriesIterator(lbls labels.Labels, chunks []storepb.AggrChunk) chunkenc.Iterator {
	adapted := make([]chunk.Chunk, 0, len(chunks))
	for _, c := range chunks {
		encoding, ok := c.GetChunkEncoding()
		if !ok {
			return series.NewErrIterator(fmt.Errorf("cannot create new chunk for series %s: unknown encoded raw data type %v", lbls, c.Raw.Type))
		}

		encoded, err := chunk.NewForEncoding(encoding)
		if err != nil {
			return series.NewErrIterator(fmt.Errorf("cannot create new chunk for series %s: %s", lbls.String(), err.Error()))
		}

		if err := encoded.UnmarshalFromBuf(c.Raw.Data); err != nil {
			return series.NewErrIterator(fmt.Errorf("cannot unmarshal chunk for series %s: %s", lbls.String(), err.Error()))
		}

		adapted = append(adapted, chunk.NewChunk(lbls, encoded, model.Time(c.MinTime), model.Time(c.MaxTime)))
	}

	return batch.NewChunkMergeIterator(nil, lbls, adapted)
}

func cmdW8DBlockStreamingIterator(input []byte) (any, error) {
	var in struct {
		Cases []w8dBlockStreamingCase `json:"cases"`
	}
	if err := json.Unmarshal(input, &in); err != nil {
		return nil, err
	}
	out := &w8dBlockStreamingResult{Results: make([]w42BatchResult, 0, len(in.Cases))}
	for _, c := range in.Cases {
		chunks := make([]storepb.AggrChunk, 0, len(c.Chunks))
		for _, raw := range c.Chunks {
			data, err := base64.StdEncoding.DecodeString(raw.RawB64)
			if err != nil {
				return nil, err
			}
			chunks = append(chunks, storepb.AggrChunk{
				MinTime: raw.MinTime,
				MaxTime: raw.MaxTime,
				Raw: storepb.Chunk{
					Type: storepb.Chunk_Encoding(raw.RawType),
					Data: data,
				},
			})
		}
		it := w8dNewBlockStreamingIterator(toPromLabels(c.Labels), chunks)
		out.Results = append(out.Results, w42BatchResult{Ops: w42RunOps(it, c.Ops)})
	}
	return out, nil
}
