// SPDX-License-Identifier: AGPL-3.0-only
// Alert template oracle: expands templates like AlertingRule.Eval in rules/alerting.go.
package main

import (
	"context"
	"encoding/json"
	"math"
	"net/url"

	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/template"
)

func init() {
	extraCommands["ruler-template"] = func(in []byte) (any, error) { return cmdRulerTemplate(in) }
}

type rulerTemplateIn struct {
	Texts     []string `json:"texts"`
	ValueBits []uint64 `json:"value_bits"`
}

type rulerTemplateOut struct {
	Output string `json:"output"`
	Error  string `json:"error"`
}

// The outer result index is the value, the inner one the text.
func cmdRulerTemplate(input []byte) ([][]rulerTemplateOut, error) {
	var in rulerTemplateIn
	if err := json.Unmarshal(input, &in); err != nil {
		return nil, err
	}
	const defs = "{{$labels := .Labels}}{{$externalLabels := .ExternalLabels}}{{$externalURL := .ExternalURL}}{{$value := .Value}}"
	out := make([][]rulerTemplateOut, len(in.ValueBits))
	for i, bits := range in.ValueBits {
		data := template.AlertTemplateData(map[string]string{}, map[string]string{}, "", promql.Sample{F: math.Float64frombits(bits)})
		for _, text := range in.Texts {
			var res rulerTemplateOut
			s, err := template.NewTemplateExpander(context.Background(), defs+text, "__alert_Test", data, 0, nil, &url.URL{}, nil).Expand()
			if err != nil {
				res.Error = err.Error()
			} else {
				res.Output = s
			}
			out[i] = append(out[i], res)
		}
	}
	return out, nil
}
