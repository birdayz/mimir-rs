package main

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
)

// Batch variants of encode-chunk / decode-chunk. Each item runs through the
// exact same helper as the single-shot subcommand; failures are reported per
// item in "err" instead of failing the whole batch.

type batchEncodeOut struct {
	ChunkB64 string `json:"chunk_b64,omitempty"`
	Err      string `json:"err,omitempty"`
}

type batchDecodeOut struct {
	chunkOut
	Err string `json:"err,omitempty"`
}

type prefixChunkIn struct {
	Encoding any    `json:"encoding"`
	ChunkB64 string `json:"chunk_b64"`
}

func safeEncodeChunk(raw []byte) (out batchEncodeOut) {
	defer func() {
		if r := recover(); r != nil {
			out = batchEncodeOut{Err: fmt.Sprintf("panic: %v", r)}
		}
	}()
	res, err := cmdEncodeChunk(raw)
	if err != nil {
		return batchEncodeOut{Err: err.Error()}
	}
	return batchEncodeOut{ChunkB64: res.BytesB64}
}

func safeDecodeChunk(raw []byte) (out batchDecodeOut) {
	defer func() {
		if r := recover(); r != nil {
			out = batchDecodeOut{Err: fmt.Sprintf("panic: %v", r)}
		}
	}()
	res, err := cmdDecodeChunk(raw)
	if err != nil {
		return batchDecodeOut{Err: err.Error()}
	}
	// The single-shot subcommand fails when its result is not JSON-encodable
	// (e.g. +Inf from a garbage prefix); report the same failure per item.
	if _, err := json.Marshal(res); err != nil {
		return batchDecodeOut{Err: "encode stdout: " + err.Error()}
	}
	return batchDecodeOut{chunkOut: *res}
}

func cmdEncodeChunksBatch(input []byte) (any, error) {
	var items []json.RawMessage
	if err := json.Unmarshal(input, &items); err != nil {
		return nil, err
	}
	out := make([]batchEncodeOut, len(items))
	for i, it := range items {
		out[i] = safeEncodeChunk(it)
	}
	return out, nil
}

func cmdDecodeChunksBatch(input []byte) (any, error) {
	var items []json.RawMessage
	if err := json.Unmarshal(input, &items); err != nil {
		return nil, err
	}
	out := make([]batchDecodeOut, len(items))
	for i, it := range items {
		out[i] = safeDecodeChunk(it)
	}
	return out, nil
}

// cmdDecodeChunkPrefixesBatch decodes every byte prefix 0..=len(raw) of each
// chunk. Result [i][n] is the decode of the first n bytes of chunk i.
func cmdDecodeChunkPrefixesBatch(input []byte) (any, error) {
	var items []prefixChunkIn
	if err := json.Unmarshal(input, &items); err != nil {
		return nil, err
	}
	out := make([][]batchDecodeOut, len(items))
	for i, it := range items {
		raw, err := base64.StdEncoding.DecodeString(it.ChunkB64)
		if err != nil {
			return nil, err
		}
		res := make([]batchDecodeOut, len(raw)+1)
		for n := 0; n <= len(raw); n++ {
			req, err := json.Marshal(decodeChunkIn{
				Encoding: it.Encoding,
				BytesB64: base64.StdEncoding.EncodeToString(raw[:n]),
			})
			if err != nil {
				return nil, err
			}
			res[n] = safeDecodeChunk(req)
		}
		out[i] = res
	}
	return out, nil
}
