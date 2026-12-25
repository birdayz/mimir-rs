// SPDX-License-Identifier: AGPL-3.0-only
// regex-fuzz-check: bulk evaluation of regex matchers through labels.NewMatcher.
package main

import (
	"encoding/base64"
	"encoding/json"
	"math/rand"
	"regexp"
	stdsyntax "regexp/syntax"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/grafana/regexp/syntax"
	"github.com/prometheus/prometheus/model/labels"
)

type regexFuzzIn struct {
	Inputs   []string `json:"inputs"`
	Patterns []string `json:"patterns"`
	Seed     int64    `json:"seed"`
	// Samples is the number of strings to derive from each pattern.
	Samples int `json:"samples"`
}

type regexFuzzCase struct {
	Error string `json:"error"`
	// Matches is a base64 bitset, bit i set if the pattern matches Inputs[i].
	Matches string `json:"matches"`
	// StdMatches is the same bitset evaluated with the standard library regexp package.
	StdMatches       string   `json:"std_matches"`
	Samples          []string `json:"samples"`
	SampleMatches    string   `json:"sample_matches"`
	StdSampleMatches string   `json:"std_sample_matches"`
	SetMatches       []string `json:"set_matches"`
	Prefix           string   `json:"prefix"`
	Optimized        bool     `json:"optimized"`
}

type regexFuzzOut struct {
	Cases []regexFuzzCase `json:"cases"`
}

func matchBits(inputs []string, match func(string) bool) string {
	bits := make([]byte, (len(inputs)+7)/8)
	for j, s := range inputs {
		if match(s) {
			bits[j/8] |= 1 << (j % 8)
		}
	}
	return base64.StdEncoding.EncodeToString(bits)
}

var fuzzRunes = []rune("abkKsS\u212a\u017f\u00e9\u00c9\u03c3\u03c2\u03a3-.1 _\n\U0001f680\u0130\u00df\ufb01\u01c5e\u0301")

// sampleRegex appends a string that re matches, ignoring empty-width assertions.
func sampleRegex(r *rand.Rand, re *syntax.Regexp, b *strings.Builder) {
	if b.Len() > 1000 {
		return
	}
	repeat := func(lo, hi int) {
		for n := lo + r.Intn(hi-lo+1); n > 0; n-- {
			sampleRegex(r, re.Sub[0], b)
		}
	}
	switch re.Op {
	case syntax.OpLiteral:
		for _, c := range re.Rune {
			if re.Flags&syntax.FoldCase != 0 {
				for n := r.Intn(4); n > 0; n-- {
					c = unicode.SimpleFold(c)
				}
			}
			b.WriteRune(c)
		}
	case syntax.OpCharClass:
		if len(re.Rune) > 0 {
			i := r.Intn(len(re.Rune)/2) * 2
			b.WriteRune(re.Rune[i] + rune(r.Intn(int(re.Rune[i+1]-re.Rune[i])+1)))
		}
	case syntax.OpAnyChar, syntax.OpAnyCharNotNL:
		b.WriteRune(fuzzRunes[r.Intn(len(fuzzRunes))])
	case syntax.OpCapture:
		sampleRegex(r, re.Sub[0], b)
	case syntax.OpStar:
		repeat(0, 3)
	case syntax.OpPlus:
		repeat(1, 3)
	case syntax.OpQuest:
		repeat(0, 1)
	case syntax.OpRepeat:
		hi := re.Max
		if hi == -1 || hi > re.Min+2 {
			hi = re.Min + 2
		}
		repeat(re.Min, hi)
	case syntax.OpConcat:
		for _, sub := range re.Sub {
			sampleRegex(r, sub, b)
		}
	case syntax.OpAlternate:
		sampleRegex(r, re.Sub[r.Intn(len(re.Sub))], b)
	}
}

// mutateSample applies one random edit, to get strings that just miss the pattern.
func mutateSample(r *rand.Rand, s string) string {
	rs := []rune(s)
	c := fuzzRunes[r.Intn(len(fuzzRunes))]
	if len(rs) == 0 {
		return string(c)
	}
	i := r.Intn(len(rs))
	switch r.Intn(6) {
	case 0:
		rs = append(rs[:i], rs[i+1:]...)
	case 1:
		rs[i] = unicode.SimpleFold(rs[i])
	case 2:
		rs[i] = c
	case 3:
		rs = rs[:i]
	case 4:
		rs = append(rs, c)
	case 5:
		rs = append([]rune{c}, rs...)
	}
	return string(rs)
}

type unicodeClassesOut struct {
	Names []string `json:"names"`
	// Boundaries holds the first and last rune of every range of every class and case pair, and
	// their neighbours.
	Boundaries []string `json:"boundaries"`
}

func cmdUnicodeClasses() (*unicodeClassesOut, error) {
	out := &unicodeClassesOut{}
	seen := map[rune]bool{}
	add := func(lo, hi, stride rune) {
		if stride > 1 {
			for c := lo; c <= hi; c += stride {
				seen[c-1], seen[c], seen[c+1] = true, true, true
			}
		}
		for _, c := range []rune{lo - 1, lo, lo + 1, hi - 1, hi, hi + 1} {
			seen[c] = true
		}
	}
	for _, tables := range []map[string]*unicode.RangeTable{unicode.Categories, unicode.Scripts} {
		for name, t := range tables {
			out.Names = append(out.Names, name)
			for _, r := range t.R16 {
				add(rune(r.Lo), rune(r.Hi), rune(r.Stride))
			}
			for _, r := range t.R32 {
				add(rune(r.Lo), rune(r.Hi), rune(r.Stride))
			}
		}
	}
	for c := rune(0); c <= unicode.MaxRune; c++ {
		if unicode.SimpleFold(c) != c {
			seen[c] = true
		}
	}
	for c := range seen {
		if utf8.ValidRune(c) {
			out.Boundaries = append(out.Boundaries, string(c))
		}
	}
	slices.Sort(out.Names)
	slices.Sort(out.Boundaries)
	return out, nil
}

func cmdRegexFuzzCheck(input []byte) (*regexFuzzOut, error) {
	var in regexFuzzIn
	if err := json.Unmarshal(input, &in); err != nil {
		return nil, err
	}
	rnd := rand.New(rand.NewSource(in.Seed))
	out := &regexFuzzOut{Cases: make([]regexFuzzCase, len(in.Patterns))}
	for i, p := range in.Patterns {
		c := &out.Cases[i]
		c.SetMatches = []string{}
		c.Samples = []string{}
		m, err := labels.NewMatcher(labels.MatchRegexp, "x", p)
		if err != nil {
			c.Error = err.Error()
			continue
		}
		std, stdErr := regexp.Compile("^(?s:" + p + ")$")
		if stdErr != nil {
			// An unterminated \Q quotes the closing parenthesis too. The standard parser is needed
			// here: the one of grafana/regexp drops (?i) where it factors K(?i).|K\s into K(?i:.|\s).
			if parsed, err := stdsyntax.Parse(p, stdsyntax.Perl|stdsyntax.DotNL); err == nil {
				std, stdErr = regexp.Compile("^(?s:" + parsed.String() + ")$")
			}
		}
		if parsed, err := syntax.Parse(p, syntax.Perl|syntax.DotNL); err == nil {
			for n := 0; n < in.Samples; n++ {
				var b strings.Builder
				sampleRegex(rnd, parsed, &b)
				s := b.String()
				if n%3 == 2 {
					s = mutateSample(rnd, s)
				}
				c.Samples = append(c.Samples, strings.ToValidUTF8(s, "?"))
			}
		}
		c.Matches = matchBits(in.Inputs, m.Matches)
		c.SampleMatches = matchBits(c.Samples, m.Matches)
		c.StdMatches, c.StdSampleMatches = c.Matches, c.SampleMatches
		if stdErr == nil {
			c.StdMatches = matchBits(in.Inputs, std.MatchString)
			c.StdSampleMatches = matchBits(c.Samples, std.MatchString)
		}
		if sm := m.SetMatches(); sm != nil {
			c.SetMatches = sm
		}
		c.Prefix = m.Prefix()
		c.Optimized = m.IsRegexOptimized()
	}
	return out, nil
}
