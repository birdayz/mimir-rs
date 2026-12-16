// SPDX-License-Identifier: AGPL-3.0-only
// Differential oracle for the Alertmanager receiver ports: runs the same inputs through
// the Go standard-library implementations the upstream notifiers are built on
// (net/mail, time, text/template's fmt, html/template) and through the pinned
// Alertmanager configuration loader (config.Load), and prints one result per case.
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	htmltemplate "html/template"
	"net/mail"
	"strings"
	"text/template"
	"time"

	amconfig "github.com/prometheus/alertmanager/config"
)

type amStdlibParityCase struct {
	Kind  string `json:"kind"`
	Input string `json:"input"`
}

func amStdlibTemplateFuncs() template.FuncMap {
	return template.FuncMap{
		"list":   func(args ...any) []any { return args },
		"append": func(l []any, v ...any) []any { return append(l, v...) },
	}
}

// amConfigAdmission runs the pinned Alertmanager loader and summarises what the
// receivers' notifiers act on: acceptance, the effective durations and the
// duration lines of the marshalled configuration.
func amConfigAdmission(input string) string {
	cfg, err := amconfig.Load(input)
	if err != nil {
		return "ERR"
	}
	var b strings.Builder
	b.WriteString("OK")
	for _, r := range cfg.Receivers {
		for _, w := range r.WebhookConfigs {
			fmt.Fprintf(&b, "\nwebhook.timeout=%d", int64(w.Timeout))
		}
		for _, p := range r.PushoverConfigs {
			fmt.Fprintf(&b, "\npushover=%d,%d,%d", int64(time.Duration(p.Retry)), int64(time.Duration(p.Expire)), int64(time.Duration(p.TTL)))
		}
	}
	for _, line := range strings.Split(cfg.String(), "\n") {
		trimmed := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(line), "- "))
		for _, key := range []string{"timeout:", "retry:", "expire:", "ttl:"} {
			if strings.HasPrefix(trimmed, key) {
				b.WriteString("\nyaml " + trimmed)
			}
		}
	}
	return b.String()
}

func runAMStdlibParityCase(c amStdlibParityCase) string {
	switch c.Kind {
	case "config":
		return amConfigAdmission(c.Input)
	case "mail":
		addrs, err := mail.ParseAddressList(c.Input)
		if err != nil {
			return "ERR"
		}
		out := make([]string, 0, len(addrs))
		for _, a := range addrs {
			out = append(out, a.Address)
		}
		return strings.Join(out, "\n")
	case "duration":
		d, err := time.ParseDuration(c.Input)
		if err != nil {
			return "ERR"
		}
		return fmt.Sprintf("%d", int64(d))
	case "text":
		t, err := template.New("").Funcs(amStdlibTemplateFuncs()).Parse(c.Input)
		if err != nil {
			return "ERR"
		}
		var b bytes.Buffer
		if err := t.Execute(&b, nil); err != nil {
			return "ERR"
		}
		return b.String()
	case "html":
		t, err := htmltemplate.New("").Funcs(htmltemplate.FuncMap(amStdlibTemplateFuncs())).Parse(c.Input)
		if err != nil {
			return "ERR"
		}
		var b bytes.Buffer
		if err := t.Execute(&b, nil); err != nil {
			return "ERR"
		}
		return b.String()
	}
	return "ERR unknown kind"
}

func cmdAMStdlibParity(input []byte) ([]string, error) {
	var cases []amStdlibParityCase
	if err := json.Unmarshal(input, &cases); err != nil {
		return nil, err
	}
	out := make([]string, len(cases))
	for i, c := range cases {
		out[i] = runAMStdlibParityCase(c)
	}
	return out, nil
}
