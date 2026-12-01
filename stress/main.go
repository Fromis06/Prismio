package main

import (
	"bufio"
	"context"
	_ "embed"
	"encoding/csv"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

//go:embed index.html
var page string
var revision = "unknown"

func deployment() string {
	if value := os.Getenv("STRESS_ENVIRONMENT"); value != "" {
		return value
	}
	return "local"
}

type Report struct {
	ID          string         `json:"id"`
	Status      string         `json:"status"`
	Error       string         `json:"error,omitempty"`
	Started     string         `json:"started"`
	Config      Config         `json:"config"`
	Environment map[string]any `json:"environment"`
	Results     []Result       `json:"results"`
	Summary     []Summary      `json:"summary"`
	Current     *Result        `json:"current,omitempty"`
}
type server struct {
	mu       sync.Mutex
	report   Report
	cancel   context.CancelFunc
	defaults Config
	reports  string
	done     chan struct{}
}

func main() {
	workerMode := flag.Bool("worker", false, "internal worker")
	clean := flag.Bool("clean", false, "remove only benchmark objects")
	events := flag.Int64("events", 0, "worker event count")
	configPath := flag.String("config", "config.json", "config file")
	reports := flag.String("reports", "reports", "report directory")
	addr := flag.String("listen", ":8090", "dashboard address")
	flag.Parse()
	if *clean {
		if e := cleanup(); e != nil {
			log.Fatal(e)
		}
		return
	}
	var c Config
	b, e := os.ReadFile(*configPath)
	if e == nil {
		e = json.Unmarshal(b, &c)
	}
	if e == nil {
		e = c.validate()
	}
	if e != nil {
		log.Fatal(e)
	}
	if *workerMode {
		r, e := worker(c, *events)
		if e != nil {
			r.Error = e.Error()
		}
		_ = json.NewEncoder(os.Stdout).Encode(map[string]any{"result": r})
		if e != nil {
			os.Exit(1)
		}
		return
	}
	if e = os.MkdirAll(*reports, 0755); e != nil {
		log.Fatal(e)
	}
	s := &server{defaults: c, reports: *reports, report: Report{Status: "idle", Config: c}}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		io.WriteString(w, page)
	})
	mux.HandleFunc("GET /api/status", func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		defer s.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(s.report)
	})
	mux.HandleFunc("POST /api/run", s.run)
	mux.HandleFunc("POST /api/stop", func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.cancel != nil {
			s.cancel()
		}
		w.WriteHeader(202)
	})
	mux.HandleFunc("GET /api/history", func(w http.ResponseWriter, r *http.Request) {
		entries, _ := os.ReadDir(s.reports)
		ids := []string{}
		for _, entry := range entries {
			if entry.IsDir() {
				ids = append(ids, entry.Name())
			}
		}
		json.NewEncoder(w).Encode(ids)
	})
	mux.Handle("GET /reports/", http.StripPrefix("/reports/", http.FileServer(http.Dir(s.reports))))
	h := &http.Server{Addr: *addr, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "POST" && (r.Header.Get("X-Prismio-Stress") != "1" || r.Header.Get("Sec-Fetch-Site") == "cross-site") {
			http.Error(w, "same-origin request required", 403)
			return
		}
		mux.ServeHTTP(w, r)
	}), ReadHeaderTimeout: 5 * time.Second}
	stopped := make(chan os.Signal, 1)
	signal.Notify(stopped, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-stopped
		s.mu.Lock()
		if s.cancel != nil {
			s.cancel()
		}
		done := s.done
		s.mu.Unlock()
		if done != nil {
			<-done
		}
		_ = h.Close()
	}()
	log.Printf("Stress dashboard: http://localhost%s", *addr)
	if e = h.ListenAndServe(); e != nil && e != http.ErrServerClosed {
		log.Fatal(e)
	}
}
func (s *server) run(w http.ResponseWriter, r *http.Request) {
	var c Config
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16384))
	dec.DisallowUnknownFields()
	if e := dec.Decode(&c); e != nil {
		http.Error(w, e.Error(), 400)
		return
	}
	if e := c.validate(); e != nil {
		http.Error(w, e.Error(), 400)
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cancel != nil {
		http.Error(w, "a suite is already running", 409)
		return
	}
	id := time.Now().UTC().Format("20060102T150405.000000000Z")
	dir := filepath.Join(s.reports, id)
	if e := os.MkdirAll(dir, 0755); e != nil {
		http.Error(w, e.Error(), 500)
		return
	}
	b, _ := json.MarshalIndent(c, "", "  ")
	if e := os.WriteFile(filepath.Join(dir, "config.json"), b, 0644); e != nil {
		http.Error(w, e.Error(), 500)
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	s.cancel = cancel
	s.done = make(chan struct{})
	s.report = Report{ID: id, Status: "running", Started: time.Now().UTC().Format(time.RFC3339), Config: c, Results: []Result{}, Environment: map[string]any{"go": runtime.Version(), "os": runtime.GOOS, "arch": runtime.GOARCH, "logical_cpus": runtime.NumCPU(), "revision": revision, "database": "PostgreSQL", "deployment": deployment(), "workload": "INSERT, sequential unique IDs, repeat('x', payload_bytes)", "measurement": "exact target COUNT polling; includes generation and drain; excludes setup, verification and cleanup"}}
	if e := s.save(dir); e != nil {
		cancel()
		s.cancel = nil
		close(s.done)
		s.report.Status = "failed"
		s.report.Error = e.Error()
		http.Error(w, e.Error(), 500)
		return
	}
	go s.suite(ctx, dir, c)
	w.WriteHeader(202)
	json.NewEncoder(w).Encode(map[string]string{"id": id})
}
func (s *server) suite(ctx context.Context, dir string, c Config) {
	defer func() { s.mu.Lock(); defer s.mu.Unlock(); s.cancel = nil; close(s.done) }()
	exe, _ := os.Executable()
	failed := false
outer:
	for _, n := range c.Events {
		for rep := 1; rep <= c.Repetitions; rep++ {
			if ctx.Err() != nil {
				break outer
			}
			r := Result{Events: n, Repetition: rep, Status: "running", Samples: []Sample{}}
			s.mu.Lock()
			s.report.Current = &r
			s.mu.Unlock()
			// Cleanup has its own deadline, independent of suite cancellation.
			if e := runCleanup(exe); e != nil {
				s.mu.Lock()
				s.report.Error = "pre-run cleanup: " + e.Error()
				s.mu.Unlock()
				failed = true
				break outer
			}
			logFile, e := os.Create(filepath.Join(dir, fmt.Sprintf("%d-%d.log", n, rep)))
			if e != nil {
				s.mu.Lock()
				s.report.Error = e.Error()
				s.mu.Unlock()
				failed = true
				break outer
			}
			runCtx, cancel := context.WithTimeout(ctx, time.Duration(c.TimeoutSeconds+15)*time.Second)
			cmd := exec.CommandContext(runCtx, exe, "-worker", "-config", filepath.Join(dir, "config.json"), "-events", strconv.FormatInt(n, 10))
			cmd.Stderr = logFile
			pipe, e := cmd.StdoutPipe()
			if e == nil {
				e = cmd.Start()
			}
			gotResult := false
			if e == nil {
				scanner := bufio.NewScanner(pipe)
				scanner.Buffer(make([]byte, 65536), 64*1024*1024)
				for scanner.Scan() {
					var msg struct {
						Sample *Sample `json:"sample"`
						Result *Result `json:"result"`
					}
					if json.Unmarshal(scanner.Bytes(), &msg) != nil {
						continue
					}
					s.mu.Lock()
					if msg.Sample != nil {
						r.Samples = append(r.Samples, *msg.Sample)
					}
					if msg.Result != nil {
						r = *msg.Result
						r.Repetition = rep
						gotResult = true
					}
					s.mu.Unlock()
				}
				scanErr := scanner.Err()
				e = cmd.Wait()
				if scanErr != nil {
					e = scanErr
				}
			}
			contextErr := runCtx.Err()
			cancel()
			logFile.Close()
			s.mu.Lock()
			if e != nil || !gotResult {
				r.Status = "failed"
				if r.Error == "" {
					if contextErr != nil {
						r.Error = contextErr.Error()
					} else {
						r.Error = fmt.Sprintf("worker did not complete: %v", e)
					}
				}
			}
			s.mu.Unlock()
			cleanErr := runCleanup(exe)
			s.mu.Lock()
			if cleanErr != nil {
				r.Status = "failed"
				r.Error += " cleanup failed: " + cleanErr.Error()
				s.report.Error = r.Error
			}
			if r.Status != "passed" {
				failed = true
			}
			s.report.Results = append(s.report.Results, r)
			s.report.Current = nil
			s.report.Summary = summarize(s.report.Results)
			if e := s.save(dir); e != nil {
				s.report.Error = "save report: " + e.Error()
				failed = true
			}
			s.mu.Unlock()
			if cleanErr != nil {
				break outer
			}
			select {
			case <-ctx.Done():
				break outer
			case <-time.After(time.Duration(c.CooldownSeconds) * time.Second):
			}
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.report.Current = nil
	s.report.Status = "completed"
	if failed {
		s.report.Status = "failed"
	}
	if ctx.Err() != nil {
		s.report.Status = "cancelled"
	}
	if e := s.save(dir); e != nil {
		s.report.Status = "failed"
		s.report.Error = e.Error()
	}
}
func runCleanup(exe string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 65*time.Second)
	defer cancel()
	out, e := exec.CommandContext(ctx, exe, "-clean").CombinedOutput()
	if e != nil {
		return fmt.Errorf("%v: %s", e, out)
	}
	return nil
}
func (s *server) save(dir string) error {
	b, e := json.MarshalIndent(s.report, "", "  ")
	if e != nil {
		return e
	}
	if e = os.WriteFile(filepath.Join(dir, "report.json"), b, 0644); e != nil {
		return e
	}
	html := strings.Replace(page, "/*REPORT_DATA*/null", string(b), 1)
	if e = os.WriteFile(filepath.Join(dir, "report.html"), []byte(html), 0644); e != nil {
		return e
	}
	f, e := os.Create(filepath.Join(dir, "runs.csv"))
	if e != nil {
		return e
	}
	defer f.Close()
	cw := csv.NewWriter(f)
	cw.Write([]string{"events", "repetition", "status", "verified", "seconds", "generate_seconds", "eps", "error"})
	for _, r := range s.report.Results {
		cw.Write([]string{fmt.Sprint(r.Events), fmt.Sprint(r.Repetition), r.Status, fmt.Sprint(r.Verified), fmt.Sprint(r.Seconds), fmt.Sprint(r.GenerateSeconds), fmt.Sprint(r.EPS), r.Error})
	}
	cw.Flush()
	if e = cw.Error(); e != nil {
		return e
	}
	var md strings.Builder
	fmt.Fprintf(&md, "# Prismio stress benchmark\n\nSuite: %s — %s\n\nINSERT-only PostgreSQL source → Prismio → PostgreSQL target. EPS = verified events / time from first write dispatch to observed target completion. Includes generation, polling and drain; excludes setup, verification and cleanup. Failed runs are excluded from EPS statistics. No warmup; cache state is uncontrolled.\n\n| Events | Passed | Failed | Mean EPS | Median | Min | Max | Population stddev |\n|---:|---:|---:|---:|---:|---:|---:|---:|\n", s.report.ID, s.report.Status)
	for _, v := range s.report.Summary {
		fmt.Fprintf(&md, "| %d | %d | %d | %.2f | %.2f | %.2f | %.2f | %.2f |\n", v.Events, v.Passed, v.Failed, v.Mean, v.Median, v.Min, v.Max, v.Stddev)
	}
	fmt.Fprintf(&md, "\nError: %s\n\nFull configuration, environment and time series: report.json. Per-run records: runs.csv. Offline charts: report.html. Raw database test data is removed after each run.\n", s.report.Error)
	return os.WriteFile(filepath.Join(dir, "report.md"), []byte(md.String()), 0644)
}
