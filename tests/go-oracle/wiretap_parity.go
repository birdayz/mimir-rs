// SPDX-License-Identifier: AGPL-3.0-only
// Tier-1 Go conformance oracle subcommands for bucketcache IterCodec and httpgrpc trace carriers.
package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"

	"github.com/go-kit/log"
	"github.com/grafana/dskit/httpgrpc"
	"github.com/grafana/dskit/tracing"
	"github.com/grafana/mimir/pkg/storage/tsdb/bucketcache"
	"github.com/grafana/mimir/pkg/util/httpgrpcutil"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/baggage"
	"go.opentelemetry.io/otel/propagation"
	tracesdk "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// --- bucketcache-iter-codec ---

type bucketcacheIterCodecIn struct {
	NilSlice     bool     `json:"nil_slice"`
	Items        []string `json:"items"`
	RawJSONB64   string   `json:"raw_json_b64"`
	RawSnappyB64 string   `json:"raw_snappy_b64"`
}

type bucketcacheIterCodecOut struct {
	JSONB64       string   `json:"json_b64"`
	SnappyB64     string   `json:"snappy_b64"`
	DecodedJSON   []string `json:"decoded_json"`
	DecodedSnappy []string `json:"decoded_snappy"`
}

func cmdBucketcacheIterCodec(input []byte) (*bucketcacheIterCodecOut, error) {
	var in bucketcacheIterCodecIn
	if err := json.Unmarshal(input, &in); err != nil {
		return nil, err
	}
	var items []string
	if in.NilSlice {
		items = nil
	} else if in.Items != nil {
		items = in.Items
	} else {
		items = []string{}
	}

	jsonCodec := bucketcache.JSONIterCodec{}
	snappyCodec := bucketcache.SnappyIterCodec{IterCodec: jsonCodec}

	jsonBytes, err := jsonCodec.Encode(items)
	if err != nil {
		return nil, err
	}
	snappyBytes, err := snappyCodec.Encode(items)
	if err != nil {
		return nil, err
	}

	out := &bucketcacheIterCodecOut{
		JSONB64:   base64.StdEncoding.EncodeToString(jsonBytes),
		SnappyB64: base64.StdEncoding.EncodeToString(snappyBytes),
	}

	if in.RawJSONB64 != "" {
		raw, err := base64.StdEncoding.DecodeString(in.RawJSONB64)
		if err != nil {
			return nil, err
		}
		decoded, err := jsonCodec.Decode(raw)
		if err != nil {
			return nil, err
		}
		if decoded == nil {
			decoded = []string{}
		}
		out.DecodedJSON = decoded
	}

	if in.RawSnappyB64 != "" {
		raw, err := base64.StdEncoding.DecodeString(in.RawSnappyB64)
		if err != nil {
			return nil, err
		}
		decoded, err := snappyCodec.Decode(raw)
		if err != nil {
			return nil, err
		}
		if decoded == nil {
			decoded = []string{}
		}
		out.DecodedSnappy = decoded
	}

	return out, nil
}

// --- httpgrpc-trace-carrier ---

type oracleHeader struct {
	Key    string   `json:"key"`
	Values []string `json:"values"`
}

type oracleSpanIn struct {
	TraceID    string `json:"trace_id"`
	SpanID     string `json:"span_id"`
	Sampled    bool   `json:"sampled"`
	TraceFlags uint8  `json:"trace_flags"`
	Tracestate string `json:"tracestate"`
	Baggage    string `json:"baggage"`
}

type httpgrpcTraceCarrierIn struct {
	Propagators        string         `json:"propagators"`
	SamplerMode        string         `json:"sampler_mode"`
	IncomingHTTP       []oracleHeader `json:"incoming_http"`
	RawHttpgrpcHeaders []oracleHeader `json:"raw_httpgrpc_headers"`
	ActiveSpan         *oracleSpanIn  `json:"active_span"`
	VerifyRustHeaders  []oracleHeader `json:"verify_rust_headers"`
}

type extractedCarrierOut struct {
	Valid            bool   `json:"valid"`
	TraceID          string `json:"trace_id"`
	SpanID           string `json:"span_id"`
	Sampled          bool   `json:"sampled"`
	Tracestate       string `json:"tracestate"`
	Baggage          string `json:"baggage"`
	JaegerDebugID    string `json:"jaeger_debug_id"`
	ChildSampled     bool   `json:"child_sampled"`
	ChildTraceparent string `json:"child_traceparent"`
	ChildUberTraceID string `json:"child_uber_trace_id"`
}

type httpgrpcTraceCarrierOut struct {
	Headers       []oracleHeader      `json:"headers"`
	GoExtracted   extractedCarrierOut `json:"go_extracted"`
	RustExtracted extractedCarrierOut `json:"rust_extracted"`
}

type debugIDCaptureProcessor struct {
	lastDebugID string
}

func (p *debugIDCaptureProcessor) OnStart(_ context.Context, s tracesdk.ReadWriteSpan) {
	for _, attr := range s.Attributes() {
		if string(attr.Key) == "jaeger-debug-id" {
			p.lastDebugID = attr.Value.AsString()
		}
	}
}
func (p *debugIDCaptureProcessor) OnEnd(tracesdk.ReadOnlySpan)       {}
func (p *debugIDCaptureProcessor) Shutdown(context.Context) error    { return nil }
func (p *debugIDCaptureProcessor) ForceFlush(context.Context) error  { return nil }

type childProbeResult struct {
	debugID          string
	childSampled     bool
	childTraceparent string
	childUberTraceID string
}

func probeChildSpan(ctx context.Context, prop propagation.TextMapPropagator, samplerMode string) (childProbeResult, error) {
	// Strip ALL ambient JAEGER_* and OTEL_* variables so inherited runner config
	// (e.g. JAEGER_REPORTER_MAX_QUEUE_SIZE or JAEGER_TAGS) can never perturb the probe.
	for _, kv := range os.Environ() {
		k, _, ok := strings.Cut(kv, "=")
		if !ok {
			continue
		}
		if strings.HasPrefix(k, "JAEGER_") || strings.HasPrefix(k, "OTEL_") {
			_ = os.Unsetenv(k)
		}
	}
	cap := &debugIDCaptureProcessor{}
	var (
		closer interface{ Close() error }
		err    error
	)
	opts := []tracing.OTelOption{
		tracing.WithTracerProviderOptions(
			tracesdk.WithRawSpanLimits(tracesdk.NewSpanLimits()),
			tracesdk.WithSpanProcessor(cap),
		),
	}
	if samplerMode == "legacy_jaeger_const0" {
		_ = os.Setenv("JAEGER_ENDPOINT", "http://127.0.0.1:1/api/traces")
		_ = os.Setenv("JAEGER_SAMPLER_TYPE", "const")
		_ = os.Setenv("JAEGER_SAMPLER_PARAM", "0")
		closer, err = tracing.NewOTelOrJaegerFromEnv("oracle", log.NewNopLogger(), opts...)
	} else {
		_ = os.Setenv("OTEL_TRACES_EXPORTER", "none")
		_ = os.Setenv("OTEL_TRACES_SAMPLER", "always_off")
		closer, err = tracing.NewOTelFromEnv("oracle", log.NewNopLogger(), opts...)
	}
	if err != nil {
		return childProbeResult{}, fmt.Errorf("init tracer (%s): %w", samplerMode, err)
	}
	// Do not call closer.Close() in legacy_jaeger_const0 mode where the batch exporter points at a dead port
	// (no spans are exported for dropped spans, and flushing against 127.0.0.1:1 would stall up to 5s).
	if samplerMode != "legacy_jaeger_const0" {
		defer closer.Close()
	}

	childCtx, span := otel.Tracer("oracle").Start(ctx, "probe")
	childSC := span.SpanContext()
	carrier := propagation.MapCarrier{}
	prop.Inject(childCtx, carrier)
	span.End()
	return childProbeResult{
		debugID:          cap.lastDebugID,
		childSampled:     childSC.IsSampled(),
		childTraceparent: carrier.Get("traceparent"),
		childUberTraceID: carrier.Get("uber-trace-id"),
	}, nil
}

func extractWithProp(prop propagation.TextMapPropagator, req *httpgrpc.HTTPRequest, samplerMode string) (extractedCarrierOut, error) {
	ctx := prop.Extract(context.Background(), (*httpgrpcutil.HttpgrpcHeadersCarrier)(req))
	sc := trace.SpanContextFromContext(ctx)
	bag := baggage.FromContext(ctx).String()
	probe, err := probeChildSpan(ctx, prop, samplerMode)
	if err != nil {
		return extractedCarrierOut{}, err
	}
	if !sc.IsValid() {
		return extractedCarrierOut{
			Valid:            false,
			Baggage:          bag,
			JaegerDebugID:    probe.debugID,
			ChildSampled:     probe.childSampled,
			ChildTraceparent: probe.childTraceparent,
			ChildUberTraceID: probe.childUberTraceID,
		}, nil
	}
	return extractedCarrierOut{
		Valid:            true,
		TraceID:          sc.TraceID().String(),
		SpanID:           sc.SpanID().String(),
		Sampled:          sc.IsSampled(),
		Tracestate:       sc.TraceState().String(),
		Baggage:          bag,
		JaegerDebugID:    probe.debugID,
		ChildSampled:     probe.childSampled,
		ChildTraceparent: probe.childTraceparent,
		ChildUberTraceID: probe.childUberTraceID,
	}, nil
}

func cmdHttpgrpcTraceCarrier(input []byte) (*httpgrpcTraceCarrierOut, error) {
	var in httpgrpcTraceCarrierIn
	if err := json.Unmarshal(input, &in); err != nil {
		return nil, err
	}

	if in.Propagators == "" {
		_ = os.Unsetenv("OTEL_PROPAGATORS")
	} else {
		_ = os.Setenv("OTEL_PROPAGATORS", in.Propagators)
	}
	prop := propagation.NewCompositeTextMapPropagator(tracing.OTelPropagatorsFromEnv()...)

	var grpcReq *httpgrpc.HTTPRequest
	if len(in.RawHttpgrpcHeaders) > 0 {
		grpcReq = &httpgrpc.HTTPRequest{
			Method: "GET",
			Url:    "/prometheus/api/v1/metadata",
		}
		for _, h := range in.RawHttpgrpcHeaders {
			grpcReq.Headers = append(grpcReq.Headers, &httpgrpc.Header{
				Key:    h.Key,
				Values: h.Values,
			})
		}
	} else {
		httpReq, err := http.NewRequest("GET", "/prometheus/api/v1/metadata", bytes.NewReader(nil))
		if err != nil {
			return nil, err
		}
		httpReq.RequestURI = "/prometheus/api/v1/metadata"
		for _, h := range in.IncomingHTTP {
			for _, v := range h.Values {
				httpReq.Header.Add(h.Key, v)
			}
		}
		grpcReq, err = httpgrpc.FromHTTPRequest(httpReq)
		if err != nil {
			return nil, err
		}
	}

	ctx := context.Background()
	if in.ActiveSpan != nil {
		if in.ActiveSpan.TraceID != "" && in.ActiveSpan.SpanID != "" {
			tid, err := trace.TraceIDFromHex(in.ActiveSpan.TraceID)
			if err != nil {
				return nil, fmt.Errorf("trace_id: %w", err)
			}
			sid, err := trace.SpanIDFromHex(in.ActiveSpan.SpanID)
			if err != nil {
				return nil, fmt.Errorf("span_id: %w", err)
			}
			flags := trace.TraceFlags(in.ActiveSpan.TraceFlags)
			if in.ActiveSpan.Sampled {
				flags |= trace.FlagsSampled
			}
			var ts trace.TraceState
			if in.ActiveSpan.Tracestate != "" {
				ts, err = trace.ParseTraceState(in.ActiveSpan.Tracestate)
				if err != nil {
					return nil, fmt.Errorf("tracestate: %w", err)
				}
			}
			sc := trace.NewSpanContext(trace.SpanContextConfig{
				TraceID:    tid,
				SpanID:     sid,
				TraceFlags: flags,
				TraceState: ts,
			})
			ctx = trace.ContextWithSpanContext(ctx, sc)
		}
		if in.ActiveSpan.Baggage != "" {
			bag, err := baggage.Parse(in.ActiveSpan.Baggage)
			if err != nil {
				return nil, fmt.Errorf("baggage: %w", err)
			}
			ctx = baggage.ContextWithBaggage(ctx, bag)
		}
	}

	prop.Inject(ctx, (*httpgrpcutil.HttpgrpcHeadersCarrier)(grpcReq))

	headers := make([]oracleHeader, 0, len(grpcReq.Headers))
	for _, h := range grpcReq.Headers {
		headers = append(headers, oracleHeader{Key: h.Key, Values: h.Values})
	}

	goExtracted, err := extractWithProp(prop, grpcReq, in.SamplerMode)
	if err != nil {
		return nil, err
	}
	out := &httpgrpcTraceCarrierOut{
		Headers:     headers,
		GoExtracted: goExtracted,
	}

	if len(in.VerifyRustHeaders) > 0 {
		rustReq := &httpgrpc.HTTPRequest{
			Method: "GET",
			Url:    "/prometheus/api/v1/metadata",
		}
		for _, h := range in.VerifyRustHeaders {
			rustReq.Headers = append(rustReq.Headers, &httpgrpc.Header{
				Key:    h.Key,
				Values: h.Values,
			})
		}
		rustExtracted, err := extractWithProp(prop, rustReq, in.SamplerMode)
		if err != nil {
			return nil, err
		}
		out.RustExtracted = rustExtracted
	}

	return out, nil
}
