// SPDX-License-Identifier: AGPL-3.0-only
// W46 frontend/ruler/Alertmanager oracles.
//
// Ported from:
// - github.com/prometheus/alertmanager/template/template.go
// - github.com/prometheus/alertmanager/notify/webhook/webhook.go
// - github.com/grafana/mimir/pkg/frontend/querymiddleware/shard_active_native_histogram_metrics.go
// - github.com/grafana/mimir/pkg/frontend/querymiddleware/codec.go
// - github.com/grafana/mimir/pkg/ruler/api.go
// - github.com/prometheus/alertmanager/config/config.go
// - github.com/prometheus/prometheus/rules/group.go
package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"time"

	"github.com/golang/snappy"
	jsoniter "github.com/json-iterator/go"
	"github.com/prometheus/alertmanager/config"
	"github.com/prometheus/alertmanager/notify/webhook"
	"github.com/prometheus/alertmanager/template"
	"github.com/prometheus/alertmanager/types"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/rules"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/util/annotations"
	"github.com/rs/cors"

	"github.com/grafana/mimir/pkg/cardinality"
	"github.com/grafana/mimir/pkg/frontend/querymiddleware"
	"github.com/grafana/mimir/pkg/mimirpb"
)

type amConfigLoadErrorIn struct {
	Config string `json:"config"`
}

type amConfigLoadErrorOut struct {
	Error string `json:"error"`
}

// am-config-load-error calls Alertmanager's real config.Load (yaml.v2
// UnmarshalStrict), which is the parser Mimir uses for tenant configurations.
func cmdAMConfigLoadError(input []byte) (*amConfigLoadErrorOut, error) {
	var in amConfigLoadErrorIn
	if err := json.Unmarshal(input, &in); err != nil {
		return nil, err
	}
	_, err := config.Load(in.Config)
	if err == nil {
		return nil, fmt.Errorf("config.Load unexpectedly succeeded")
	}
	return &amConfigLoadErrorOut{Error: err.Error()}, nil
}

type exponentialBucketsIn struct {
	Min   float64 `json:"min"`
	Max   float64 `json:"max"`
	Count int     `json:"count"`
}

type exponentialBucketsOut struct {
	BucketBits []uint64 `json:"bucket_bits"`
}

// prometheus-exponential-buckets calls client_golang's real
// prometheus.ExponentialBucketsRange (used by querymiddleware codecMetrics).
// Buckets are returned as raw IEEE-754 bits so the Rust side can assert exact
// parity without relying on serde_json's shortest-roundtrip float parser.
func cmdPrometheusExponentialBuckets(input []byte) (*exponentialBucketsOut, error) {
	var in exponentialBucketsIn
	if err := json.Unmarshal(input, &in); err != nil {
		return nil, err
	}
	buckets := prometheus.ExponentialBucketsRange(in.Min, in.Max, in.Count)
	out := &exponentialBucketsOut{BucketBits: make([]uint64, len(buckets))}
	for i, bucket := range buckets {
		out.BucketBits[i] = math.Float64bits(bucket)
	}
	return out, nil
}

type corsPreflightIn struct {
	Origin         string            `json:"origin"`
	RequestMethod  string            `json:"request_method"`
	RequestHeaders []string          `json:"request_headers"`
	Header         map[string]string `json:"header"`
}

type corsPreflightOut struct {
	Status  int               `json:"status"`
	Headers map[string]string `json:"headers"`
}

// am-cors-preflight runs rs/cors.Default around the same
// setResponseHeaders-like handler used by Alertmanager's v2 API.
func cmdAMCORSHeaders(input []byte) (*corsPreflightOut, error) {
	var in corsPreflightIn
	if err := json.Unmarshal(input, &in); err != nil {
		return nil, err
	}
	next := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
	})
	h := cors.Default().Handler(next)
	req := httptest.NewRequest(http.MethodOptions, "/api/v2/status", nil)
	req.Header.Set("Origin", in.Origin)
	req.Header.Set("Access-Control-Request-Method", in.RequestMethod)
	for _, value := range in.RequestHeaders {
		req.Header.Add("Access-Control-Request-Headers", value)
	}
	for name, value := range in.Header {
		req.Header.Set(name, value)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	res := rec.Result()
	defer res.Body.Close()
	out := &corsPreflightOut{Status: res.StatusCode, Headers: map[string]string{}}
	for name, values := range res.Header {
		out.Headers[name] = strings.Join(values, ", ")
	}
	return out, nil
}

type codecQueryResponseIn struct {
	Status      string      `json:"status"`
	ResultType  string      `json:"result_type"`
	Labels      []LabelJSON `json:"labels"`
	TimestampMs int64       `json:"timestamp_ms"`
	Value       float64     `json:"value"`
}

type codecQueryResponseOut struct {
	JSON string `json:"json"`
}

// codec-query-response uses Mimir's own jsoniter configuration, including the
// registered PrometheusData/SampleStream/FloatSample encoders, to encode a
// query-range style response.
func cmdCodecQueryResponse(input []byte) (*codecQueryResponseOut, error) {
	var in codecQueryResponseIn
	if err := json.Unmarshal(input, &in); err != nil {
		return nil, err
	}
	status := in.Status
	if status == "" {
		status = "success"
	}
	resultType := in.ResultType
	if resultType == "" {
		resultType = "matrix"
	}
	jsonCfg := jsoniter.Config{
		EscapeHTML:             false,
		SortMapKeys:            true,
		ValidateJsonRawMessage: true,
	}.Froze()
	resp := &querymiddleware.PrometheusResponse{
		Status: status,
		Data: &querymiddleware.PrometheusData{
			ResultType: resultType,
			Result: []querymiddleware.SampleStream{{
				Labels:  toLabelAdapters(in.Labels),
				Samples: []mimirpb.FloatSample{{TimestampMs: in.TimestampMs, Value: in.Value}},
			}},
		},
	}
	body, err := jsonCfg.Marshal(resp)
	if err != nil {
		return nil, err
	}
	body = append(body, '\n')
	return &codecQueryResponseOut{JSON: string(body)}, nil
}

type amTemplateDataIn struct {
	Receiver string `json:"receiver"`
}

type amTemplateDataOut struct {
	Receiver    string `json:"receiver"`
	Status      string `json:"status"`
	URL         string `json:"url"`
	WebhookJSON string `json:"webhook_json"`
	Fingerprint string `json:"fingerprint"`
}

// am-template-data builds Alertmanager's template.Data for a receiver, including
// regexp.QuoteMeta, then renders __alertmanagerURL and the webhook v4 payload.
func cmdAMTemplateData(input []byte) (*amTemplateDataOut, error) {
	var in amTemplateDataIn
	if err := json.Unmarshal(input, &in); err != nil {
		return nil, err
	}
	tmpl, err := template.FromGlobs(nil)
	if err != nil {
		return nil, err
	}
	externalURL, err := url.Parse("http://am.example")
	if err != nil {
		return nil, err
	}
	tmpl.ExternalURL = externalURL

	alert := &types.Alert{
		Alert: model.Alert{
			Labels: model.LabelSet{
				"alertname": "TestAlert",
				"team":      "ops",
			},
			Annotations: model.LabelSet{
				"summary": "hello",
			},
			StartsAt:     time.Date(2020, 1, 2, 3, 4, 5, 0, time.UTC),
			EndsAt:       time.Time{},
			GeneratorURL: "http://generator.example/graph?g0.expr=up",
		},
		UpdatedAt: time.Date(2020, 1, 2, 3, 4, 5, 0, time.UTC),
	}
	data := tmpl.Data(
		in.Receiver,
		model.LabelSet{"alertname": "TestAlert"},
		model.LabelSet{"route": "default"},
		"unknown",
		alert,
	)
	urlText, err := tmpl.ExecuteTextString(`{{ template "__alertmanagerURL" . }}`, data)
	if err != nil {
		return nil, err
	}
	msg := &webhook.Message{
		Data:            data,
		Version:         "4",
		GroupKey:        `{}:{alertname="TestAlert"}`,
		TruncatedAlerts: 0,
	}
	var payload bytes.Buffer
	if err := json.NewEncoder(&payload).Encode(msg); err != nil {
		return nil, err
	}
	return &amTemplateDataOut{
		Receiver:    data.Receiver,
		Status:      data.Status,
		URL:         urlText,
		WebhookJSON: payload.String(),
		Fingerprint: data.Alerts[0].Fingerprint,
	}, nil
}

type anhMarshalIn struct {
	SeriesCount    uint64   `json:"series_count"`
	BucketCount    uint64   `json:"bucket_count"`
	MinBucketCount uint64   `json:"min_bucket_count"`
	MaxBucketCount uint64   `json:"max_bucket_count"`
	Metric         string   `json:"metric"`
	Encoding       string   `json:"encoding"`
	Partials       []string `json:"partials"`
}

type anhMarshalOut struct {
	Status          int    `json:"status"`
	ContentType     string `json:"content_type"`
	ContentEncoding string `json:"content_encoding,omitempty"`
	BodyB64         string `json:"body_b64"`
}

// anh-marshal reproduces the active-native-histogram merge response marshaling.
// Without partials it marshals the real cardinality response types and jsoniter
// ConfigDefault encoder. With partials it is a hand copy of the middleware's
// sequential top-level field scan (the middleware itself is unexported), so it
// proves the copied merge logic, not the production middleware path.
func cmdANHMarshal(input []byte) (*anhMarshalOut, error) {
	var in anhMarshalIn
	if err := json.Unmarshal(input, &in); err != nil {
		return nil, err
	}
	encoding := in.Encoding
	if encoding == "" {
		encoding = "json"
	}
	if len(in.Partials) > 0 {
		return anhMarshalPartials(in.Partials, encoding)
	}

	metric := in.Metric
	if metric == "" {
		metric = "metric_1"
	}
	item := cardinality.ActiveMetricWithBucketCount{
		Metric:         metric,
		SeriesCount:    in.SeriesCount,
		BucketCount:    in.BucketCount,
		MinBucketCount: in.MinBucketCount,
		MaxBucketCount: in.MaxBucketCount,
	}
	item.UpdateAverage()
	return anhMarshalMerged(cardinality.ActiveNativeHistogramMetricsResponse{
		Data: []cardinality.ActiveMetricWithBucketCount{item},
	}, encoding), nil
}

func anhMarshalMerged(
	merged cardinality.ActiveNativeHistogramMetricsResponse,
	encoding string,
) *anhMarshalOut {
	body, err := jsoniter.Marshal(merged)
	status := 200
	if err != nil {
		status = 500
		body = []byte(fmt.Sprintf(`{"status":"error","error":"%s"}`, err.Error()))
	}
	return anhResponse(status, body, encoding)
}

func anhMarshalPartials(partials []string, encoding string) (*anhMarshalOut, error) {
	metricIdx := map[string]int{}
	metrics := make([]*cardinality.ActiveMetricWithBucketCount, 0)
	mergeErr := ""

	update := func(item *cardinality.ActiveMetricWithBucketCount) {
		if item == nil || len(item.Metric) == 0 {
			return
		}
		if idx, ok := metricIdx[item.Metric]; ok {
			metrics[idx].SeriesCount += item.SeriesCount
			metrics[idx].BucketCount += item.BucketCount
			if item.MinBucketCount < metrics[idx].MinBucketCount {
				metrics[idx].MinBucketCount = item.MinBucketCount
			}
			if item.MaxBucketCount > metrics[idx].MaxBucketCount {
				metrics[idx].MaxBucketCount = item.MaxBucketCount
			}
			return
		}
		metricIdx[item.Metric] = len(metrics)
		metrics = append(metrics, item)
	}

	for _, partial := range partials {
		it := jsoniter.ConfigFastest.BorrowIterator(make([]byte, 4096))
		it.Reset(bytes.NewReader([]byte(partial)))
		foundData := false
		var err error
		for it.Error == nil {
			field := it.ReadObject()
			if field == "error" {
				err = fmt.Errorf("error in partial response: %s", it.ReadString())
				break
			}
			if field == "data" {
				foundData = true
				break
			}
			it.ReadAny()
		}
		if err == nil && !foundData {
			err = fmt.Errorf("expected data field at top level, found %s", it.CurrentBuffer())
		}
		if err == nil && it.WhatIsNext() != jsoniter.ArrayValue {
			err = errors.New("expected data field to contain an array")
		}
		if err == nil {
			for it.ReadArray() {
				item := cardinality.ActiveMetricWithBucketCount{}
				it.ReadVal(&item)
				update(&item)
			}
			if it.Error != nil {
				err = it.Error
			}
		}
		jsoniter.ConfigFastest.ReturnIterator(it)
		if err != nil {
			mergeErr = err.Error()
			break
		}
	}

	merged := cardinality.ActiveNativeHistogramMetricsResponse{}
	status := 200
	if mergeErr != "" {
		merged.Status = "error"
		merged.Error = "error merging partial responses: " + mergeErr
		status = 500
	} else {
		sort.Slice(metrics, func(i, j int) bool { return metrics[i].Metric < metrics[j].Metric })
		for _, item := range metrics {
			item.UpdateAverage()
			merged.Data = append(merged.Data, *item)
		}
	}
	body, err := jsoniter.Marshal(merged)
	if err != nil {
		status = 500
		body = []byte(fmt.Sprintf(`{"status":"error","error":"%s"}`, err.Error()))
	}
	out := anhResponse(status, body, encoding)
	return out, nil
}

func anhResponse(status int, body []byte, encoding string) *anhMarshalOut {
	out := &anhMarshalOut{
		Status:      status,
		ContentType: "application/json",
	}
	if encoding == "snappy" {
		out.ContentEncoding = "snappy"
		body = snappy.Encode(nil, body)
	}
	out.BodyB64 = base64.StdEncoding.EncodeToString(body)
	return out
}


type anhMiddlewareIn struct {
	Partials []string `json:"partials"`
}

// anh-middleware runs the real, unexported
// shardActiveNativeHistogramMetricsMiddleware. Because mergeResponses and the
// middleware constructor are unexported, this generates a temporary helper
// test inside the upstream querymiddleware package, runs it, and returns the
// actual response from the production code path.
func cmdANHMiddleware(input []byte) (*anhMarshalOut, error) {
	var in anhMiddlewareIn
	if err := json.Unmarshal(input, &in); err != nil {
		return nil, err
	}
	// The oracle runs from an arbitrary working directory. Its executable
	// lives under <mimir>/.ref/mimir/cmd/..., so resolve the module root from
	// the executable path. The helper must be a file in the querymiddleware
	// package itself to reach the unexported middleware constructor.
	exe, err := os.Executable()
	if err != nil {
		return nil, err
	}
	moduleRoot := filepath.Dir(filepath.Dir(filepath.Dir(exe)))
	pkgDir := filepath.Join(moduleRoot, "pkg", "frontend", "querymiddleware")
	if _, err := os.Stat(pkgDir); err != nil {
		return nil, err
	}

	helper := `package querymiddleware

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/go-kit/log"
	"github.com/grafana/dskit/user"

	"github.com/grafana/mimir/pkg/cardinality"
	"github.com/grafana/mimir/pkg/storage/sharding"
)

type w46PartialRoundTripper struct{ partials [][]byte }

func (p w46PartialRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) {
	if err := r.ParseForm(); err != nil {
		return nil, err
	}
	req, err := cardinality.DecodeActiveSeriesRequestFromValues(r.Form)
	if err != nil {
		return nil, err
	}
	shard, _, err := sharding.ShardFromMatchers(req.Matchers)
	if err != nil {
		return nil, err
	}
	idx := 0
	if shard != nil {
		idx = int(shard.ShardIndex)
	}
	if idx >= len(p.partials) {
		idx = 0
	}
	return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewReader(p.partials[idx])), Header: http.Header{}}, nil
}

type w46Limits struct{ Limits }

func (w46Limits) QueryShardingTotalShards(string) int     { return 2 }
func (w46Limits) QueryShardingMaxShardedQueries(string) int { return 128 }
func (w46Limits) CardinalityShardingMaxShardedQueries(string) int {
	return 0
}

func w46RunANHMiddleware(partials [][]byte) (int, http.Header, []byte, error) {
	upstream := w46PartialRoundTripper{partials: partials}
	mw := newShardActiveNativeHistogramMetricsMiddleware(upstream, 0, w46Limits{}, log.NewNopLogger())
	req := httptest.NewRequest(http.MethodPost, "/api/v1/cardinality/active_native_histogram_metrics?selector=%7B__name__%3D~%22.%2B%22%7D", nil)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	ctx := user.InjectOrgID(req.Context(), "test")
	req = req.WithContext(ctx)
	resp, err := mw.RoundTrip(req)
	if err != nil {
		return 0, nil, nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	return resp.StatusCode, resp.Header, body, err
}

func TestW46ANHMiddlewareOracle(t *testing.T) {
	var rawPartials []string
	if err := json.NewDecoder(os.Stdin).Decode(&rawPartials); err != nil {
		t.Fatal(err)
	}
	partials := make([][]byte, len(rawPartials))
	for i, partial := range rawPartials {
		partials[i] = []byte(partial)
	}
	status, header, body, err := w46RunANHMiddleware(partials)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]any{
		"status": status,
		"header": header,
		"body":   body,
	}
	json.NewEncoder(os.Stdout).Encode(out)
}
`
	helperFile, err := os.CreateTemp(pkgDir, "w46anh*_test.go")
	if err != nil {
		return nil, err
	}
	helperPath := helperFile.Name()
	defer os.Remove(helperPath)
	if _, err := helperFile.WriteString(helper); err != nil {
		_ = helperFile.Close()
		return nil, err
	}
	if err := helperFile.Close(); err != nil {
		return nil, err
	}

	payload, err := json.Marshal(in.Partials)
	if err != nil {
		return nil, err
	}
	cmd := exec.Command("go", "test", "-mod=vendor", "-v", "-run", "^TestW46ANHMiddlewareOracle$", "-count=1", ".")
	cmd.Dir = pkgDir
	cmd.Stdin = bytes.NewReader(payload)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("go test %s: %w: %s%s", cmd.Args, err, stdout.String(), stderr.String())
	}
	line, err := readJSONLine(stdout.Bytes())
	if err != nil {
		return nil, err
	}
	var out struct {
		Status int `json:"status"`
		Header http.Header `json:"header"`
		Body []byte `json:"body"`
	}
	if err := json.Unmarshal(line, &out); err != nil {
		return nil, fmt.Errorf("decode helper output %q: %w", stdout.String(), err)
	}
	result := &anhMarshalOut{
		Status:      out.Status,
		ContentType: out.Header.Get("Content-Type"),
		BodyB64:     base64.StdEncoding.EncodeToString(out.Body),
	}
	if encoding := out.Header.Get("Content-Encoding"); encoding != "" {
		result.ContentEncoding = encoding
	}
	return result, nil
}

func readJSONLine(data []byte) ([]byte, error) {
	for _, line := range bytes.Split(data, []byte("\n")) {
		if len(line) > 0 && line[0] == '{' {
			return line, nil
		}
	}
	return nil, fmt.Errorf("no JSON line in %q", data)
}


type failOnceRestoreQueryable struct {
	calls int
}

func (q *failOnceRestoreQueryable) Querier(int64, int64) (storage.Querier, error) {
	return &failOnceRestoreQuerier{q: q}, nil
}

type failOnceRestoreQuerier struct {
	q *failOnceRestoreQueryable
}

func (*failOnceRestoreQuerier) LabelValues(context.Context, string, *storage.LabelHints, ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	return nil, nil, nil
}

func (*failOnceRestoreQuerier) LabelNames(context.Context, *storage.LabelHints, ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	return nil, nil, nil
}

func (*failOnceRestoreQuerier) Close() error { return nil }

func (q *failOnceRestoreQuerier) Select(context.Context, bool, *storage.SelectHints, ...*labels.Matcher) storage.SeriesSet {
	q.q.calls++
	if q.q.calls == 1 {
		return storage.ErrSeriesSet(errors.New("restore failed once"))
	}
	return storage.EmptySeriesSet()
}

type rulerRestoreSample struct {
	Labels      []LabelJSON `json:"labels"`
	TimestampMs int64       `json:"timestamp_ms"`
	Value       float64     `json:"value"`
}

type rulerRestoreOut struct {
	QueryCalls       int                  `json:"query_calls"`
	Restored         bool                 `json:"restored"`
	ShouldRestore    bool                 `json:"should_restore"`
	FirstEvalSamples int                  `json:"first_eval_samples"`
	Samples          []rulerRestoreSample `json:"samples"`
}

// ruler-restore drives the real Prometheus rule group restore path with a
// queryable that fails ALERTS_FOR_STATE once, then evaluates the rule again.
func cmdRulerRestore(input []byte) (*rulerRestoreOut, error) {
	_ = input
	expr, err := parser.NewParser(parser.Options{}).ParseExpr("up")
	if err != nil {
		return nil, err
	}
	queryable := &failOnceRestoreQueryable{}
	queryFunc := func(context.Context, string, time.Time) (promql.Vector, error) {
		return promql.Vector{{
			Metric: labels.FromStrings("__name__", "up", "job", "test"),
			F:      1,
		}}, nil
	}
	externalURL, _ := url.Parse("http://external.example")
	rule := rules.NewAlertingRule(
		"TestAlert",
		expr,
		0,
		0,
		labels.FromStrings("job", "test"),
		labels.FromStrings("severity", "page"),
		labels.EmptyLabels(),
		externalURL.String(),
		false,
		slog.New(slog.DiscardHandler),
	)
	opts := &rules.ManagerOptions{
		QueryFunc:       queryFunc,
		Queryable:       queryable,
		Context:         context.Background(),
		OutageTolerance: time.Hour,
		ForGracePeriod:  10 * time.Minute,
	}
	group := rules.NewGroup(rules.GroupOptions{
		Name:          "g",
		File:          "f",
		Interval:      time.Minute,
		Rules:         []rules.Rule{rule},
		ShouldRestore: true,
		Opts:          opts,
	})

	ts0 := time.Unix(1700000000, 0).UTC()
	first, err := rule.Eval(context.Background(), 0, ts0, queryFunc, externalURL, 0)
	if err != nil {
		return nil, err
	}
	group.RestoreForState(ts0)

	second, err := rule.Eval(context.Background(), 0, ts0.Add(time.Minute), queryFunc, externalURL, 0)
	if err != nil {
		return nil, err
	}
	samples := make([]rulerRestoreSample, 0, len(second))
	for _, sample := range second {
		samples = append(samples, rulerRestoreSample{
			Labels:      fromPromLabels(sample.Metric),
			TimestampMs: sample.T,
			Value:       sample.F,
		})
	}
	shouldRestore := reflect.ValueOf(group).Elem().FieldByName("shouldRestore").Bool()
	return &rulerRestoreOut{
		QueryCalls:       queryable.calls,
		Restored:         rule.Restored(),
		ShouldRestore:    shouldRestore,
		FirstEvalSamples: len(first),
		Samples:          samples,
	}, nil
}
