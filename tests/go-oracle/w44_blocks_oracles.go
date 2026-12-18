// SPDX-License-Identifier: AGPL-3.0-only
// W44 blocks conformance oracles.
//
// Ported from github.com/grafana/mimir/pkg/storage/tsdb/block/markers.go,
// pkg/storage/tsdb/block/block.go and pkg/compactor/split_merge_grouper.go.
package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"strings"
	"time"

	"github.com/go-kit/log"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/thanos-io/objstore"

	"github.com/grafana/dskit/services"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/prometheus/tsdb"

	"github.com/grafana/mimir/pkg/compactor"
	"github.com/grafana/mimir/pkg/storage/bucket"
	"github.com/grafana/mimir/pkg/storage/tsdb/block"
)

type w44ConfigProvider struct {
	splitGroups int
	splitShards int
	oooShards   int
}

func (p w44ConfigProvider) S3SSEType(string) string                 { return "" }
func (p w44ConfigProvider) S3SSEKMSKeyID(string) string             { return "" }
func (p w44ConfigProvider) S3SSEKMSEncryptionContext(string) string { return "" }
func (p w44ConfigProvider) CompactorBlocksRetentionPeriod(string) time.Duration {
	return 0
}
func (p w44ConfigProvider) CompactorSplitAndMergeShards(string) int {
	return p.splitShards
}
func (p w44ConfigProvider) CompactorOOOSplitAndMergeShards(string) int {
	return p.oooShards
}
func (p w44ConfigProvider) CompactorSplitGroups(string) int {
	return p.splitGroups
}
func (p w44ConfigProvider) CompactorTenantShardSize(string) int { return 0 }
func (p w44ConfigProvider) CompactorPartialBlockDeletionDelay(string) (time.Duration, bool) {
	return 0, true
}
func (p w44ConfigProvider) CompactorBlockUploadEnabled(string) bool           { return false }
func (p w44ConfigProvider) CompactorBlockUploadValidationEnabled(string) bool { return false }
func (p w44ConfigProvider) CompactorBlockUploadVerifyChunks(string) bool      { return false }
func (p w44ConfigProvider) CompactorBlockUploadMaxBlockSizeBytes(string) int64 {
	return 0
}
func (p w44ConfigProvider) CompactorMaxLookback(string) time.Duration { return 0 }
func (p w44ConfigProvider) CompactorMaxPerBlockUploadConcurrency(string) int {
	return 1
}
func (p w44ConfigProvider) FloatChunkEncoding(string) chunkenc.Encoding {
	return chunkenc.EncXOR
}

type readMarkerRequest struct {
	BlockID string `json:"block_id"`
	Version *int   `json:"version"`
	Raw     string `json:"raw"`
}

type readMarkerResponse struct {
	Accepted bool   `json:"accepted"`
	Error    string `json:"error,omitempty"`
	Version  int    `json:"version"`
	Details  string `json:"details"`
}

func cmdReadMarker(input []byte) (any, error) {
	var req readMarkerRequest
	if err := json.Unmarshal(input, &req); err != nil {
		return nil, err
	}
	id, err := ulid.Parse(req.BlockID)
	if err != nil {
		return nil, err
	}
	raw := req.Raw
	if raw == "" {
		mark := block.DeletionMark{ID: id, Version: 1, Details: "details", DeletionTime: 1234}
		if req.Version != nil {
			mark.Version = *req.Version
		}
		encoded, err := json.Marshal(mark)
		if err != nil {
			return nil, err
		}
		raw = string(encoded)
	}

	rawBucket := objstore.NewInMemBucket()
	bkt := bucket.NewUserBucketClient("user-1", rawBucket, nil)
	if err := bkt.Upload(context.Background(), req.BlockID+"/"+block.DeletionMarkFilename, strings.NewReader(raw)); err != nil {
		return nil, err
	}
	marker := &block.DeletionMark{}
	err = block.ReadMarker(context.Background(), log.NewNopLogger(), bkt, req.BlockID, marker)
	if err != nil {
		return readMarkerResponse{Accepted: false, Error: err.Error()}, nil
	}
	return readMarkerResponse{
		Accepted: true,
		Version:  marker.Version,
		Details:  marker.Details,
	}, nil
}

type markForDeletionRequest struct {
	BlockID string `json:"block_id"`
	Details string `json:"details"`
}

type markForDeletionResponse struct {
	JSON    string `json:"json"`
	Version int    `json:"version"`
	Details string `json:"details"`
	Counter int    `json:"counter"`
}

func cmdMarkForDeletion(input []byte) (any, error) {
	var req markForDeletionRequest
	if err := json.Unmarshal(input, &req); err != nil {
		return nil, err
	}
	id, err := ulid.Parse(req.BlockID)
	if err != nil {
		return nil, err
	}
	bkt := objstore.NewInMemBucket()
	counter := prometheus.NewCounter(prometheus.CounterOpts{Name: "marked", Help: "marked"})
	if err := block.MarkForDeletion(context.Background(), log.NewNopLogger(), bkt, id, req.Details, counter); err != nil {
		return nil, err
	}
	r, err := bkt.Get(context.Background(), req.BlockID+"/"+block.DeletionMarkFilename)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	data, err := io.ReadAll(r)
	if err != nil {
		return nil, err
	}
	var marker block.DeletionMark
	if err := json.Unmarshal(data, &marker); err != nil {
		return nil, err
	}
	return markForDeletionResponse{
		JSON:    base64.StdEncoding.EncodeToString(data),
		Version: marker.Version,
		Details: marker.Details,
		Counter: int(testutil.ToFloat64(counter)),
	}, nil
}

type splitBlock struct {
	ID      string            `json:"id"`
	MinTime int64             `json:"min_time"`
	MaxTime int64             `json:"max_time"`
	Level   int               `json:"level"`
	Labels  map[string]string `json:"labels"`
}

type splitMergePlanRequest struct {
	SplitGroups int          `json:"split_groups"`
	SplitShards int          `json:"split_shards"`
	Ranges      []int64      `json:"ranges"`
	Blocks      []splitBlock `json:"blocks"`
}

type splitMergeJob struct {
	Key            string   `json:"key"`
	IDs            []string `json:"ids"`
	UseSplitting   bool     `json:"use_splitting"`
	SplittingShard uint32   `json:"splitting_shards"`
}

func cmdSplitMergePlan(input []byte) (any, error) {
	var req splitMergePlanRequest
	if err := json.Unmarshal(input, &req); err != nil {
		return nil, err
	}
	blocks := make(map[ulid.ULID]*block.Meta, len(req.Blocks))
	for _, b := range req.Blocks {
		id, err := ulid.Parse(b.ID)
		if err != nil {
			return nil, err
		}
		meta := &block.Meta{
			ULID:    id,
			MinTime: b.MinTime,
			MaxTime: b.MaxTime,
			Thanos:  block.ThanosMeta{Labels: b.Labels},
		}
		meta.Compaction = tsdb.BlockMetaCompaction{Level: b.Level}
		blocks[id] = meta
	}
	grouper := compactor.NewSplitAndMergeGrouper(
		"user-1",
		req.Ranges,
		w44ConfigProvider{splitGroups: req.SplitGroups, splitShards: req.SplitShards},
		log.NewNopLogger(),
	)
	jobs, err := grouper.Groups(blocks)
	if err != nil {
		return nil, err
	}
	out := make([]splitMergeJob, 0, len(jobs))
	for _, job := range jobs {
		ids := job.IDs()
		encoded := make([]string, 0, len(ids))
		for _, id := range ids {
			encoded = append(encoded, id.String())
		}
		out = append(out, splitMergeJob{
			Key:            job.Key(),
			IDs:            encoded,
			UseSplitting:   job.UseSplitting(),
			SplittingShard: job.SplittingShards(),
		})
	}
	return out, nil
}

type cleanPartialRequest struct {
	BlockID string `json:"block_id"`
	Version int    `json:"version"`
}

type cleanPartialResponse struct {
	BlockExists   bool    `json:"block_exists"`
	MarkExists    bool    `json:"mark_exists"`
	BlocksCleaned float64 `json:"blocks_cleaned"`
	BlocksFailed  float64 `json:"blocks_failed"`
}

func counterValue(reg *prometheus.Registry, name string) float64 {
	families, err := reg.Gather()
	if err != nil {
		return -1
	}
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		var total float64
		for _, metric := range family.GetMetric() {
			total += metric.GetCounter().GetValue()
		}
		return total
	}
	return 0
}

func cmdCleanPartial(input []byte) (any, error) {
	var req cleanPartialRequest
	if err := json.Unmarshal(input, &req); err != nil {
		return nil, err
	}
	id, err := ulid.Parse(req.BlockID)
	if err != nil {
		return nil, err
	}
	ctx := context.Background()
	bkt := objstore.NewInMemBucket()
	mark := block.DeletionMark{
		ID:           id,
		Version:      req.Version,
		Details:      "source of compacted block",
		DeletionTime: time.Now().Unix(),
	}
	markBytes, err := json.Marshal(mark)
	if err != nil {
		return nil, err
	}
	if err := bkt.Upload(ctx, "user-1/"+req.BlockID+"/index", strings.NewReader("index")); err != nil {
		return nil, err
	}
	if err := bkt.Upload(ctx, "user-1/"+req.BlockID+"/"+block.DeletionMarkFilename, bytes.NewReader(markBytes)); err != nil {
		return nil, err
	}
	reg := prometheus.NewPedanticRegistry()
	cleaner := compactor.NewBlocksCleaner(
		compactor.BlocksCleanerConfig{
			DeletionDelay:                 12 * time.Hour,
			CleanupInterval:               time.Hour,
			CleanupConcurrency:            1,
			DeleteBlocksConcurrency:       1,
			GetDeletionMarkersConcurrency: 1,
			UpdateBlocksConcurrency:       1,
		},
		bkt,
		func(string) (bool, error) { return true, nil },
		w44ConfigProvider{},
		log.NewNopLogger(),
		reg,
	)
	if err := services.StartAndAwaitRunning(ctx, cleaner); err != nil {
		return nil, err
	}
	defer services.StopAndAwaitTerminated(ctx, cleaner) //nolint:errcheck
	blockExists, err := bkt.Exists(ctx, "user-1/"+req.BlockID+"/index")
	if err != nil {
		return nil, err
	}
	markExists, err := bkt.Exists(ctx, "user-1/"+req.BlockID+"/"+block.DeletionMarkFilename)
	if err != nil {
		return nil, err
	}
	return cleanPartialResponse{
		BlockExists:   blockExists,
		MarkExists:    markExists,
		BlocksCleaned: counterValue(reg, "cortex_compactor_blocks_cleaned_total"),
		BlocksFailed:  counterValue(reg, "cortex_compactor_block_cleanup_failures_total"),
	}, nil
}

func init() {
	extraCommands["read-marker"] = cmdReadMarker
	extraCommands["mark-for-deletion"] = cmdMarkForDeletion
	extraCommands["split-merge-plan"] = cmdSplitMergePlan
	extraCommands["clean-partial"] = cmdCleanPartial
}
