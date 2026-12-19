package main

import (
	"encoding/json"

	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/prometheus/prometheus/model/labels"
)

type w7fLabelsIn struct {
	Sets [][]LabelJSON `json:"sets"`
}

type w7fLabelsOut struct {
	Hash     []uint64 `json:"hash"`
	ByteSize []uint64 `json:"byte_size"`
	Bytes    [][]byte `json:"bytes"`
	Compare  [][]int  `json:"compare"`
}

func cmdW7FLabelsNew(input []byte) (any, error) {
	var in w7fLabelsIn
	if err := json.Unmarshal(input, &in); err != nil {
		return nil, err
	}
	all := make([]labels.Labels, len(in.Sets))
	out := &w7fLabelsOut{
		Hash:     make([]uint64, len(in.Sets)),
		ByteSize: make([]uint64, len(in.Sets)),
		Bytes:    make([][]byte, len(in.Sets)),
		Compare:  make([][]int, len(in.Sets)),
	}
	for i, set := range in.Sets {
		ls := mimirpb.FromLabelAdaptersToLabelsWithCopy(toLabelAdapters(set))
		all[i] = ls
		out.Hash[i] = ls.Hash()
		out.ByteSize[i] = ls.ByteSize()
		out.Bytes[i] = ls.Bytes(nil)
		out.Compare[i] = make([]int, len(in.Sets))
	}
	for i := range all {
		for j := range all {
			switch c := labels.Compare(all[i], all[j]); {
			case c < 0:
				out.Compare[i][j] = -1
			case c > 0:
				out.Compare[i][j] = 1
			default:
				out.Compare[i][j] = 0
			}
		}
	}
	return out, nil
}
