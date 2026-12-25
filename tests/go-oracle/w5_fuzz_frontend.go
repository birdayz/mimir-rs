// SPDX-License-Identifier: AGPL-3.0-only
// Wave 5 query-frontend fuzz oracle: replays HTTP query requests through the real
// querymiddleware.NewTripperware on top of a shard-aware in-memory PromQL downstream.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/go-kit/log"
	"github.com/grafana/dskit/cache"
	"github.com/grafana/dskit/flagext"
	"github.com/grafana/dskit/user"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/storage"

	apierror "github.com/grafana/mimir/pkg/api/error"
	"github.com/grafana/mimir/pkg/frontend/querymiddleware"
	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/storage/sharding"
	"github.com/grafana/mimir/pkg/streamingpromql"
	"github.com/grafana/mimir/pkg/util/limiter"
	"github.com/grafana/mimir/pkg/util/propagation"
	"github.com/grafana/mimir/pkg/util/validation"
)

type w5FrontendRequest struct {
	Series          []w5SeriesIn        `json:"series"`
	Shards          int                 `json:"shards"`
	SplitIntervalMs int64               `json:"split_interval_ms"`
	Cache           bool                `json:"cache"`
	Engine          string              `json:"engine"`
	Requests        []w5FrontendHTTPReq `json:"requests"`
}

type w5FrontendHTTPReq struct {
	URI     string            `json:"uri"`
	Headers map[string]string `json:"headers"`
}

type w5FrontendHTTPResp struct {
	Status int    `json:"status"`
	Body   string `json:"body"`
	Error  string `json:"error,omitempty"`
}

type w5FrontendResponse struct {
	Responses []w5FrontendHTTPResp `json:"responses"`
}

type w5ShardedQueryable struct{ series []storage.Series }

func (q *w5ShardedQueryable) Querier(_, _ int64) (storage.Querier, error) {
	return &w5ShardedQuerier{w4PromQuerier{series: q.series}}, nil
}

type w5ShardedQuerier struct{ w4PromQuerier }

func (q *w5ShardedQuerier) Select(ctx context.Context, _ bool, hints *storage.SelectHints, matchers ...*labels.Matcher) storage.SeriesSet {
	shard, rest, err := sharding.RemoveShardFromMatchers(matchers)
	if err != nil {
		return storage.ErrSeriesSet(err)
	}
	in := q.w4PromQuerier
	if shard != nil {
		in.series = nil
		for _, s := range q.series {
			if s.Labels().Hash()%shard.ShardCount == shard.ShardIndex {
				in.series = append(in.series, s)
			}
		}
	}
	return in.Select(ctx, true, hints, rest...)
}

func w5LabelStrings(l labels.Labels) []string {
	out := make([]string, 0, 2*l.Len())
	l.Range(func(l labels.Label) { out = append(out, l.Name, l.Value) })
	return out
}

// w5EncodeQueryResponse mirrors protobufCodec.Encode in pkg/api/protobuf_codec.go, which is not exported.
func w5EncodeQueryResponse(res *promql.Result, query string) ([]byte, error) {
	status, err := mimirpb.StatusFromPrometheusString("success")
	if err != nil {
		return nil, err
	}
	warnings, infos := res.Warnings.AsStrings(query, 0, 0)
	p := mimirpb.QueryResponse{Status: status, Warnings: warnings, Infos: infos}
	switch v := res.Value.(type) {
	case promql.String:
		p.Data = &mimirpb.QueryResponse_String_{String_: &mimirpb.StringData{TimestampMs: v.T, Value: v.V}}
	case promql.Scalar:
		p.Data = &mimirpb.QueryResponse_Scalar{Scalar: &mimirpb.ScalarData{TimestampMs: v.T, Value: v.V}}
	case promql.Vector:
		out := &mimirpb.VectorData{}
		for _, s := range v {
			if s.H == nil {
				out.Samples = append(out.Samples, mimirpb.VectorSample{Metric: w5LabelStrings(s.Metric), TimestampMs: s.T, Value: s.F})
			} else {
				out.Histograms = append(out.Histograms, mimirpb.VectorHistogram{Metric: w5LabelStrings(s.Metric), TimestampMs: s.T, Histogram: *mimirpb.FloatHistogramFromPrometheusModel(s.H)})
			}
		}
		p.Data = &mimirpb.QueryResponse_Vector{Vector: out}
	case promql.Matrix:
		out := &mimirpb.MatrixData{}
		for _, s := range v {
			ms := mimirpb.MatrixSeries{Metric: w5LabelStrings(s.Metric)}
			for _, f := range s.Floats {
				ms.Samples = append(ms.Samples, mimirpb.FloatSample{TimestampMs: f.T, Value: f.F})
			}
			for _, h := range s.Histograms {
				ms.Histograms = append(ms.Histograms, mimirpb.FloatHistogramPair{TimestampMs: h.T, Histogram: mimirpb.FloatHistogramFromPrometheusModel(h.H)})
			}
			out.Series = append(out.Series, ms)
		}
		p.Data = &mimirpb.QueryResponse_Matrix{Matrix: out}
	}
	return p.Marshal()
}

func w5HTTPResponse(status int, contentType string, body []byte) *http.Response {
	return &http.Response{
		StatusCode:    status,
		Header:        http.Header{"Content-Type": []string{contentType}},
		Body:          io.NopCloser(bytes.NewReader(body)),
		ContentLength: int64(len(body)),
	}
}

func w5JSONError(status int, kind, msg string) *http.Response {
	body, _ := json.Marshal(map[string]string{"status": "error", "errorType": kind, "error": msg})
	return w5HTTPResponse(status, "application/json", body)
}

func w5ParamMs(v string) (int64, error) {
	f, err := strconv.ParseFloat(v, 64)
	return int64(math.Round(f * 1000)), err
}

func w5FrontendDownstream(series []storage.Series) http.RoundTripper {
	queryable := &w5ShardedQueryable{series: series}
	engine := w4PrometheusEngine(false)
	return querymiddleware.RoundTripFunc(func(r *http.Request) (*http.Response, error) {
		if err := r.ParseForm(); err != nil {
			return nil, err
		}
		var (
			ctx   = r.Context()
			query = r.Form.Get("query")
			qry   promql.Query
		)
		if querymiddleware.IsRangeQuery(r.URL.Path) {
			start, err := w5ParamMs(r.Form.Get("start"))
			if err != nil {
				return nil, err
			}
			end, err := w5ParamMs(r.Form.Get("end"))
			if err != nil {
				return nil, err
			}
			step, err := w5ParamMs(r.Form.Get("step"))
			if err != nil {
				return nil, err
			}
			qry, err = engine.NewRangeQuery(ctx, queryable, nil, query, msToTime(start), msToTime(end), time.Duration(step)*time.Millisecond)
			if err != nil {
				return w5JSONError(http.StatusBadRequest, "bad_data", err.Error()), nil
			}
		} else {
			ts, err := w5ParamMs(r.Form.Get("time"))
			if err != nil {
				return nil, err
			}
			qry, err = engine.NewInstantQuery(ctx, queryable, nil, query, msToTime(ts))
			if err != nil {
				return w5JSONError(http.StatusBadRequest, "bad_data", err.Error()), nil
			}
		}
		defer qry.Close()
		res := qry.Exec(ctx)
		if res.Err != nil {
			return w5JSONError(http.StatusUnprocessableEntity, "execution", res.Err.Error()), nil
		}
		if _, ok := res.Value.(promql.String); ok {
			return w5JSONError(http.StatusBadRequest, "bad_data", "string results are not supported by the harness"), nil
		}
		body, err := w5EncodeQueryResponse(res, query)
		if err != nil {
			return nil, err
		}
		return w5HTTPResponse(http.StatusOK, mimirpb.QueryResponseMimeType, body), nil
	})
}

func cmdFrontendQueryExact(input []byte) (*w5FrontendResponse, error) {
	var req w5FrontendRequest
	if err := json.Unmarshal(input, &req); err != nil {
		return nil, err
	}

	var limits validation.Limits
	flagext.DefaultValues(&limits)
	limits.QueryShardingTotalShards = req.Shards
	limits.QueryShardingMaxShardedQueries = 0
	limits.QueryShardingMaxRegexpSizeBytes = 0
	limits.MaxQueryParallelism = 8
	limits.MaxCacheFreshness = 0
	limits.ResultsCacheTTL = model.Duration(time.Hour)
	limits.ResultsCacheTTLForOutOfOrderTimeWindow = model.Duration(time.Hour)
	limits.EnabledPromQLExperimentalFunctions = flagext.StringSliceCSV{"all"}
	limits.EnabledPromQLBinopFillModifiers = flagext.StringSliceCSV{"all"}

	cfg := querymiddleware.Config{
		SplitQueriesByInterval: time.Duration(req.SplitIntervalMs) * time.Millisecond,
		CacheResults:           req.Cache,
		ShardedQueries:         req.Shards > 0,
	}
	var cacheClient cache.Cache
	if req.Cache {
		cacheClient = cache.NewMockCache()
	}

	engine := w4PrometheusEngine(false)
	if req.Engine == "mimir" {
		opts := streamingpromql.NewTestEngineOpts()
		// Like createQueryFrontendPromQLEngineOptions in pkg/mimir/modules.go.
		opts.EagerLoadSelectors = true
		// See cmdPromQueryExact.
		opts.Pedantic = false
		mimirEngine, err := w4MimirEngineWithOpts(opts, false)
		if err != nil {
			return nil, err
		}
		engine = mimirEngine
	}

	logger := log.NewNopLogger()
	codec := querymiddleware.NewCodec(nil, 5*time.Minute, "protobuf", nil, &propagation.NoopInjector{}, logger)
	tw, err := querymiddleware.NewTripperware(
		cfg, logger, validation.NewOverrides(limits, nil), streamingpromql.NewStaticQueryLimitsProvider(), codec,
		cacheClient, querymiddleware.PrometheusResponseExtractor{}, engine,
		promql.EngineOpts{NoStepSubqueryIntervalFn: func(int64) int64 { return 60000 }},
		nil, false, false, nil, nil, limiter.NewInflightMemoryConsumptionTracker(nil, nil),
	)
	if err != nil {
		return nil, err
	}

	series := make([]storage.Series, 0, len(req.Series))
	for _, s := range req.Series {
		series = append(series, w5BuildSeries(s))
	}
	rt := tw(w5FrontendDownstream(series))

	out := &w5FrontendResponse{}
	for _, r := range req.Requests {
		resp, err := w5FrontendDo(rt, r)
		if err != nil {
			// Like apierror.HTTPResponseFromError: only the innermost APIError reaches the client.
			apiErr := &apierror.APIError{Message: err.Error()}
			errors.As(err, &apiErr)
			resp = w5FrontendHTTPResp{Error: string(apiErr.Type) + ": " + apiErr.Message}
		}
		out.Responses = append(out.Responses, resp)
	}
	return out, nil
}

func w5FrontendDo(rt http.RoundTripper, r w5FrontendHTTPReq) (w5FrontendHTTPResp, error) {
	u, err := url.Parse(r.URI)
	if err != nil {
		return w5FrontendHTTPResp{}, err
	}
	httpReq := (&http.Request{Method: http.MethodGet, URL: u, RequestURI: r.URI, Header: http.Header{}, Body: http.NoBody}).
		WithContext(user.InjectOrgID(context.Background(), "tenant-a"))
	for k, v := range r.Headers {
		httpReq.Header.Set(k, v)
	}
	resp, err := rt.RoundTrip(httpReq)
	if err != nil {
		return w5FrontendHTTPResp{}, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return w5FrontendHTTPResp{}, err
	}
	return w5FrontendHTTPResp{Status: resp.StatusCode, Body: string(body)}, nil
}
