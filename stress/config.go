package main

import (
	"fmt"
	"math"
	"sort"
)

type Config struct {
	Events          []int64 `json:"events"`
	Repetitions     int     `json:"repetitions"`
	Writers         int     `json:"writers"`
	TransactionSize int64   `json:"transaction_size"`
	PayloadBytes    int     `json:"payload_bytes"`
	SampleMS        int     `json:"sample_ms"`
	TimeoutSeconds  int     `json:"timeout_seconds"`
	CooldownSeconds int     `json:"cooldown_seconds"`
	Workers         int32   `json:"workers"`
	BatchSize       int64   `json:"batch_size"`
	BatchTimeoutMS  int64   `json:"batch_timeout_ms"`
	Tuning          string  `json:"tuning"`
}

func (c Config) validate() error {
	if len(c.Events) == 0 || len(c.Events) > 20 {
		return fmt.Errorf("choose 1–20 event sizes")
	}
	seen := map[int64]bool{}
	for _, n := range c.Events {
		if seen[n] {
			return fmt.Errorf("duplicate event size; use repetitions instead")
		}
		seen[n] = true
		if n < 1 || n > 100000000 {
			return fmt.Errorf("events must be 1–100,000,000")
		}
	}
	if c.Repetitions < 1 || c.Repetitions > 100 || c.Writers < 1 || c.Writers > 64 || c.TransactionSize < 1 || c.TransactionSize > 100000 || c.PayloadBytes < 1 || c.PayloadBytes > 65536 || c.SampleMS < 100 || c.SampleMS > 60000 || c.TimeoutSeconds < 10 || c.TimeoutSeconds > 86400 || c.CooldownSeconds < 0 || c.CooldownSeconds > 3600 || c.Workers < 1 || c.Workers > 128 || c.BatchSize < 1 || c.BatchSize > 200000 || c.BatchTimeoutMS < 1 || c.BatchTimeoutMS > 60000 {
		return fmt.Errorf("configuration outside supported ranges; see README")
	}
	if c.Tuning != "manual" && c.Tuning != "automatic" {
		return fmt.Errorf("tuning must be manual or automatic")
	}
	return nil
}

type Sample struct {
	Seconds   float64 `json:"seconds"`
	Generated int64   `json:"generated"`
	Captured  int64   `json:"captured"`
	Applied   int64   `json:"applied"`
	EPS       float64 `json:"eps"`
	HeapMB    float64 `json:"heap_mb"`
}
type Result struct {
	SourceVersion   string   `json:"source_postgres_version,omitempty"`
	TargetVersion   string   `json:"target_postgres_version,omitempty"`
	Events          int64    `json:"events"`
	Repetition      int      `json:"repetition"`
	Status          string   `json:"status"`
	Error           string   `json:"error,omitempty"`
	Seconds         float64  `json:"seconds"`
	GenerateSeconds float64  `json:"generate_seconds"`
	EPS             float64  `json:"eps"`
	Verified        bool     `json:"verified"`
	Samples         []Sample `json:"samples"`
}
type Summary struct {
	Events int64   `json:"events"`
	Passed int     `json:"passed"`
	Failed int     `json:"failed"`
	Mean   float64 `json:"mean"`
	Median float64 `json:"median"`
	Min    float64 `json:"min"`
	Max    float64 `json:"max"`
	Stddev float64 `json:"stddev"`
}

func summarize(results []Result) []Summary {
	groups := map[int64][]Result{}
	for _, r := range results {
		groups[r.Events] = append(groups[r.Events], r)
	}
	out := []Summary{}
	for n, rs := range groups {
		s := Summary{Events: n}
		values := []float64{}
		for _, r := range rs {
			if r.Status == "passed" && r.Verified {
				values = append(values, r.EPS)
			} else {
				s.Failed++
			}
		}
		s.Passed = len(values)
		if len(values) > 0 {
			sort.Float64s(values)
			s.Min = values[0]
			s.Max = values[len(values)-1]
			for _, v := range values {
				s.Mean += v
			}
			s.Mean /= float64(len(values))
			s.Median = (values[(len(values)-1)/2] + values[len(values)/2]) / 2
			for _, v := range values {
				s.Stddev += (v - s.Mean) * (v - s.Mean)
			}
			s.Stddev = math.Sqrt(s.Stddev / float64(len(values)))
		}
		out = append(out, s)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Events < out[j].Events })
	return out
}
