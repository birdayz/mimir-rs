package main

// Deterministic series model shared by the writer and the readback verifier.

import (
	"encoding/binary"
	"math"
	"strconv"
)

const (
	tickMs     = int64(15000)
	nFloatK    = 3600 // per metric (requests_total, temperature)
	nHistK     = 600
	nGroups    = 64
	metricReq  = "soak_requests_total"
	metricTemp = "soak_temperature"
	metricHist = "soak_latency_seconds"
)

var tenants = []string{"tenant-a", "tenant-b", "tenant-c", "tenant-d", "tenant-e"}

func tenantSalt(t int) int64 { return int64(t) * 1000003 }

func groupOf(k int) string    { return "g" + pad2(k%nGroups) }
func instanceOf(k int) string { return "inst-" + strconv.Itoa(k/10) }
func jobOf(k int) string      { return "job-" + strconv.Itoa(k%10) }

func pad2(i int) string {
	if i < 10 {
		return "0" + strconv.Itoa(i)
	}
	return strconv.Itoa(i)
}

// n is the absolute tick number (ts_ms / 15000).
func reqValue(t, k int, n int64) float64 {
	return float64(n*int64(k%5+1) + tenantSalt(t))
}

func tempValue(t, k int, n int64) float64 {
	v := (int64(k)*7919 + n*104729 + tenantSalt(t)) % 100000
	return float64(v) + float64(k)/8192.0
}

type histVal struct {
	count, zero uint64
	sum         float64
	buckets     [5]uint64 // schema 0, indexes -2..2
}

func histValue(t, k int, n int64) histVal {
	var h histVal
	h.zero = uint64(n)
	var c uint64 = h.zero
	for i := 0; i < 5; i++ {
		h.buckets[i] = uint64(n)*uint64(i+1) + uint64(k%7) + uint64(t)
		c += h.buckets[i]
	}
	h.count = c
	h.sum = float64(n) * 0.25 * float64(k%4+1)
	return h
}

// ---- protobuf encoding (prometheus remote write v1) ----

func appendVarint(b []byte, v uint64) []byte {
	for v >= 0x80 {
		b = append(b, byte(v)|0x80)
		v >>= 7
	}
	return append(b, byte(v))
}
func appendTag(b []byte, field, wt int) []byte { return appendVarint(b, uint64(field<<3|wt)) }
func appendFixed64(b []byte, field int, f float64) []byte {
	b = appendTag(b, field, 1)
	var tmp [8]byte
	binary.LittleEndian.PutUint64(tmp[:], math.Float64bits(f))
	return append(b, tmp[:]...)
}
func appendVarintField(b []byte, field int, v uint64) []byte {
	return appendVarint(appendTag(b, field, 0), v)
}
func appendSintField(b []byte, field int, v int64) []byte {
	return appendVarint(appendTag(b, field, 0), uint64((v<<1)^(v>>63)))
}
func appendBytesField(b []byte, field int, p []byte) []byte {
	b = appendTag(b, field, 2)
	b = appendVarint(b, uint64(len(p)))
	return append(b, p...)
}
func appendLabel(b []byte, k, v string) []byte {
	var p []byte
	p = appendBytesField(p, 1, []byte(k))
	p = appendBytesField(p, 2, []byte(v))
	return appendBytesField(b, 1, p)
}

// labels must be sorted: __name__ < group < instance < job
func encodeLabels(metric string, k int) []byte {
	var b []byte
	b = appendLabel(b, "__name__", metric)
	b = appendLabel(b, "group", groupOf(k))
	b = appendLabel(b, "instance", instanceOf(k))
	b = appendLabel(b, "job", jobOf(k))
	return b
}

func encodeFloatTS(dst, lbls []byte, v float64, ts int64) []byte {
	body := append([]byte(nil), lbls...)
	var s []byte
	s = appendFixed64(s, 1, v)
	s = appendVarintField(s, 2, uint64(ts))
	body = appendBytesField(body, 2, s)
	return appendBytesField(dst, 1, body)
}

func encodeHistTS(dst, lbls []byte, h histVal, ts int64) []byte {
	body := append([]byte(nil), lbls...)
	var p []byte
	p = appendVarintField(p, 1, h.count)
	p = appendFixed64(p, 3, h.sum)
	p = appendSintField(p, 4, 0)
	p = appendFixed64(p, 5, 0.001)
	p = appendVarintField(p, 6, h.zero)
	var span []byte
	span = appendSintField(span, 1, -2)
	span = appendVarintField(span, 2, 5)
	p = appendBytesField(p, 11, span)
	var prev int64
	for i := 0; i < 5; i++ {
		cur := int64(h.buckets[i])
		p = appendSintField(p, 12, cur-prev)
		prev = cur
	}
	p = appendVarintField(p, 15, uint64(ts))
	body = appendBytesField(body, 4, p)
	return appendBytesField(dst, 1, body)
}

func encodeMetadata(dst []byte) []byte {
	type md struct {
		typ        uint64
		name, help string
	}
	for _, m := range []md{{1, metricReq, "Total soak requests."}, {2, metricTemp, "Soak temperature gauge."}, {3, metricHist, "Soak latency native histogram."}} {
		var b []byte
		b = appendVarintField(b, 1, m.typ)
		b = appendBytesField(b, 2, []byte(m.name))
		b = appendBytesField(b, 4, []byte(m.help))
		dst = appendBytesField(dst, 3, b)
	}
	return dst
}
