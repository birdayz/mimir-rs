// Differential oracle for the Alertmanager receiver ports: runs the same inputs through
// the Go standard-library implementations the upstream notifiers are built on
// (net/mail, time, text/template's fmt, html/template) and prints one result per case.
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	htmltemplate "html/template"
	"net/mail"
	"os"
	"strings"
	"text/template"
	"time"
)

type testCase struct {
	Kind  string `json:"kind"`
	Input string `json:"input"`
}

func funcs() template.FuncMap {
	return template.FuncMap{
		"list":   func(args ...any) []any { return args },
		"append": func(l []any, v ...any) []any { return append(l, v...) },
	}
}

func run(c testCase) string {
	switch c.Kind {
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
		t, err := template.New("").Funcs(funcs()).Parse(c.Input)
		if err != nil {
			return "ERR"
		}
		var b bytes.Buffer
		if err := t.Execute(&b, nil); err != nil {
			return "ERR"
		}
		return b.String()
	case "html":
		t, err := htmltemplate.New("").Funcs(htmltemplate.FuncMap(funcs())).Parse(c.Input)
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

func main() {
	var cases []testCase
	if err := json.NewDecoder(os.Stdin).Decode(&cases); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	out := make([]string, len(cases))
	for i, c := range cases {
		out[i] = run(c)
	}
	if err := json.NewEncoder(os.Stdout).Encode(out); err != nil {
		os.Exit(2)
	}
}
