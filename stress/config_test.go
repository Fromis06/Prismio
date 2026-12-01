package main

import (
	"encoding/json"
	"math"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func defaultTestConfig(t *testing.T) Config {
	t.Helper()
	b, e := os.ReadFile("config.json")
	if e != nil {
		t.Fatal(e)
	}
	var c Config
	if e = json.Unmarshal(b, &c); e != nil {
		t.Fatal(e)
	}
	return c
}
func TestValidation(t *testing.T) {
	c := defaultTestConfig(t)
	if e := c.validate(); e != nil {
		t.Fatal(e)
	}
	for _, change := range []func(*Config){func(c *Config) { c.Events = nil }, func(c *Config) { c.Events = []int64{0} }, func(c *Config) { c.Repetitions = 0 }, func(c *Config) { c.SampleMS = 0 }, func(c *Config) { c.TransactionSize = 0 }, func(c *Config) { c.TimeoutSeconds = -1 }, func(c *Config) { c.Tuning = "typo" }} {
		bad := c
		change(&bad)
		if bad.validate() == nil {
			t.Fatal("invalid config accepted")
		}
	}
}
func TestSummaryExcludesFailures(t *testing.T) {
	r := []Result{{Events: 100, Status: "passed", Verified: true, EPS: 10}, {Events: 100, Status: "passed", Verified: true, EPS: 30}, {Events: 100, Status: "failed", EPS: 999}, {Events: 100, Status: "passed", Verified: false, EPS: 900}, {Events: 1, Status: "failed"}}
	s := summarize(r)
	if len(s) != 2 || s[0].Events != 1 || s[0].Passed != 0 || s[1].Passed != 2 || s[1].Failed != 2 || s[1].Mean != 20 || s[1].Median != 20 || math.Abs(s[1].Stddev-10) > 1e-9 {
		t.Fatalf("bad summaries: %+v", s)
	}
}
func TestOfflineReportEscapesScriptAndExportsFailure(t *testing.T) {
	dir := t.TempDir()
	s := server{report: Report{ID: "test", Status: "failed", Config: defaultTestConfig(t), Results: []Result{{Events: 1, Status: "failed", Error: "</script><script>alert(1)</script>"}}}}
	if e := s.save(dir); e != nil {
		t.Fatal(e)
	}
	for _, name := range []string{"report.json", "report.md", "report.html", "runs.csv"} {
		b, e := os.ReadFile(filepath.Join(dir, name))
		if e != nil || len(b) == 0 {
			t.Fatalf("missing %s: %v", name, e)
		}
		if name == "report.html" && strings.Contains(string(b), "</script><script>alert") {
			t.Fatal("unsafe embedded JSON")
		}
	}
}

func TestRunRejectsInvalidAndConcurrentSuites(t *testing.T) {
	c := defaultTestConfig(t)
	b, _ := json.Marshal(c)
	s := server{cancel: func() {}}
	w := httptest.NewRecorder()
	s.run(w, httptest.NewRequest("POST", "/api/run", strings.NewReader(string(b))))
	if w.Code != 409 {
		t.Fatalf("concurrent suite: got %d", w.Code)
	}
	c.Events = []int64{100, 100}
	b, _ = json.Marshal(c)
	w = httptest.NewRecorder()
	s.run(w, httptest.NewRequest("POST", "/api/run", strings.NewReader(string(b))))
	if w.Code != 400 {
		t.Fatalf("duplicate sizes: got %d", w.Code)
	}
}
