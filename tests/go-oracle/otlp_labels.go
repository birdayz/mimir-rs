// SPDX-License-Identifier: AGPL-3.0-only
// OTLP label oracle: series and exemplar labels from the real OTLP converter,
// configured like otelMetricsToSeriesAndMetadata in pkg/distributor/otel.go.
package main

import (
	"context"
	"encoding/json"
	"math"

	"github.com/prometheus/prometheus/config"
	"github.com/prometheus/prometheus/storage/remote/otlptranslator/prometheusremotewrite"
	"go.opentelemetry.io/collector/pdata/pmetric/pmetricotlp"

	"github.com/grafana/mimir/pkg/distributor/otlpappender"
)

func init() {
	extraCommands["otlp-labels"] = func(in []byte) (any, error) { return cmdOTLPLabels(in) }
}

type otlpLabelsIn struct {
	Body                      []byte   `json:"body"`
	PromoteResourceAttributes []string `json:"promote_resource_attributes"`
	PromoteScopeMetadata      bool     `json:"promote_scope_metadata"`
	AllowUTF8                 bool     `json:"allow_utf8"`
}

type otlpLabelsExemplar struct {
	Labels    [][2]string `json:"labels"`
	ValueBits uint64      `json:"value_bits"`
	Timestamp int64       `json:"timestamp"`
}

type otlpLabelsSeries struct {
	Labels    [][2]string          `json:"labels"`
	Exemplars []otlpLabelsExemplar `json:"exemplars"`
}

type otlpLabelsOut struct {
	// The request in OTLP JSON.
	JSON         []byte             `json:"json"`
	FromProtobuf []otlpLabelsSeries `json:"from_protobuf"`
	FromJSON     []otlpLabelsSeries `json:"from_json"`
}

func cmdOTLPLabels(input []byte) (*otlpLabelsOut, error) {
	var in otlpLabelsIn
	if err := json.Unmarshal(input, &in); err != nil {
		return nil, err
	}
	req := pmetricotlp.NewExportRequest()
	if err := req.UnmarshalProto(in.Body); err != nil {
		return nil, err
	}
	asJSON, err := req.MarshalJSON()
	if err != nil {
		return nil, err
	}
	fromJSON := pmetricotlp.NewExportRequest()
	if err := fromJSON.UnmarshalJSON(asJSON); err != nil {
		return nil, err
	}
	out := &otlpLabelsOut{JSON: asJSON}
	if out.FromProtobuf, err = otlpLabelsConvert(req, &in); err != nil {
		return nil, err
	}
	out.FromJSON, err = otlpLabelsConvert(fromJSON, &in)
	return out, err
}

func otlpLabelsConvert(req pmetricotlp.ExportRequest, in *otlpLabelsIn) ([]otlpLabelsSeries, error) {
	appender := otlpappender.NewCombinedAppender()
	converter := prometheusremotewrite.NewPrometheusConverter(appender)
	if _, err := converter.FromMetrics(context.Background(), req.Metrics(), prometheusremotewrite.Settings{
		PromoteResourceAttributes: prometheusremotewrite.NewPromoteResourceAttributes(config.OTLPConfig{
			PromoteResourceAttributes: in.PromoteResourceAttributes,
		}),
		PromoteScopeMetadata:                 in.PromoteScopeMetadata,
		AllowUTF8:                            in.AllowUTF8,
		LabelNameUnderscoreSanitization:      true,
		LabelNamePreserveMultipleUnderscores: true,
	}); err != nil {
		return nil, err
	}
	series, _ := appender.GetResult()
	out := make([]otlpLabelsSeries, 0, len(series))
	for _, ts := range series {
		s := otlpLabelsSeries{Labels: [][2]string{}, Exemplars: []otlpLabelsExemplar{}}
		for _, l := range ts.Labels {
			s.Labels = append(s.Labels, [2]string{string(l.Name), string(l.Value)})
		}
		for _, e := range ts.Exemplars {
			ex := otlpLabelsExemplar{Labels: [][2]string{}, ValueBits: math.Float64bits(e.Value), Timestamp: e.TimestampMs}
			for _, l := range e.Labels {
				ex.Labels = append(ex.Labels, [2]string{string(l.Name), string(l.Value)})
			}
			s.Exemplars = append(s.Exemplars, ex)
		}
		out = append(out, s)
	}
	return out, nil
}
