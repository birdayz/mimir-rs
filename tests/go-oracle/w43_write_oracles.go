// SPDX-License-Identifier: AGPL-3.0-only
// W43 write-path oracle: raw-byte series sharding tokens.
//
// Ported from github.com/grafana/mimir/pkg/mimirpb/series_sharding.go
package main

import (
	"encoding/base64"
	"encoding/json"

	"github.com/grafana/mimir/pkg/mimirpb"
)

func init() {
	extraCommands["hash-series-bytes"] = func(in []byte) (any, error) {
		return cmdHashSeriesBytes(in)
	}
}

type hashSeriesBytesIn struct {
	UserID string            `json:"user_id"`
	Labels []labelBytesJSON `json:"labels"`
}

type labelBytesJSON struct {
	NameB64  string `json:"name_b64"`
	ValueB64 string `json:"value_b64"`
}

type hashSeriesBytesOut struct {
	Token uint32 `json:"token"`
}

func cmdHashSeriesBytes(input []byte) (*hashSeriesBytesOut, error) {
	var in hashSeriesBytesIn
	if err := json.Unmarshal(input, &in); err != nil {
		return nil, err
	}
	ls := make([]mimirpb.LabelAdapter, 0, len(in.Labels))
	for _, l := range in.Labels {
		name, err := base64.StdEncoding.DecodeString(l.NameB64)
		if err != nil {
			return nil, err
		}
		value, err := base64.StdEncoding.DecodeString(l.ValueB64)
		if err != nil {
			return nil, err
		}
		ls = append(ls, mimirpb.LabelAdapter{Name: string(name), Value: string(value)})
	}
	return &hashSeriesBytesOut{Token: mimirpb.ShardByAllLabelAdapters(in.UserID, ls)}, nil
}
