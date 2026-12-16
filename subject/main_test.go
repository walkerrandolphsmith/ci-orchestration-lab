package ledger

// The test harness of the subject: a modeled clock, a pipeline report, and
// the knobs the experiments turn.
//
// Knobs (environment variables):
//
//	LAB_TIME_SCALE  real seconds per modeled second (default 0.005, so a
//	                modeled 10 minute pipeline takes 3 real seconds)
//	LAB_FLAKE_RATE  chance that one change's verification test flakes
//	                (default 0: no flakes)
//	LAB_FLAKE_SEED  seed for the flake draws (default "lab")
//	LAB_RUN_ID      id of the pipeline run, mixed into the seed so a rerun
//	                of the same commit draws again (default "local")
//	LAB_CHANGES     comma-separated change ids to verify; unset means every
//	                change in changes/, empty means none
//	LAB_REPORT      path of a JSON report to write (optional)

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// modeledSetup is what a real pipeline pays before the first test runs:
// checkout, toolchain, module download and build.
const modeledSetup = 2 * time.Minute

var (
	timeScale    = envFloat("LAB_TIME_SCALE", 0.005)
	flakeRate    = envFloat("LAB_FLAKE_RATE", 0)
	flakeSeed    = envString("LAB_FLAKE_SEED", "lab")
	runID        = envString("LAB_RUN_ID", "local")
	modeledNanos atomic.Int64

	failedMu sync.Mutex
	failed   []string
)

func envFloat(name string, def float64) float64 {
	v, ok := os.LookupEnv(name)
	if !ok || v == "" {
		return def
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil || f < 0 {
		fmt.Fprintf(os.Stderr, "lab: ignoring %s=%q: want a number >= 0\n", name, v)
		return def
	}
	return f
}

func envString(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

// modeledSleep stands in for slow work. It adds d to the modeled clock and
// sleeps d scaled by LAB_TIME_SCALE in real time.
func modeledSleep(d time.Duration) {
	modeledNanos.Add(int64(d))
	time.Sleep(time.Duration(float64(d) * timeScale))
}

// track records the test's name in the report if it fails.
func track(t *testing.T) {
	t.Helper()
	t.Cleanup(func() {
		if t.Failed() {
			failedMu.Lock()
			failed = append(failed, t.Name())
			failedMu.Unlock()
		}
	})
}

// Report is the pipeline report the executors read.
type Report struct {
	RunID          string   `json:"run_id"`
	Passed         bool     `json:"passed"`
	Changes        []string `json:"changes"`
	FailedTests    []string `json:"failed_tests"`
	ModeledSeconds float64  `json:"modeled_seconds"`
	RealSeconds    float64  `json:"real_seconds"`
	TimeScale      float64  `json:"time_scale"`
	FlakeRate      float64  `json:"flake_rate"`
	FlakeSeed      string   `json:"flake_seed"`
}

func TestMain(m *testing.M) {
	start := time.Now()
	modeledSleep(modeledSetup)
	code := m.Run()

	changes, err := selectedChangeIDs()
	if err != nil {
		fmt.Fprintf(os.Stderr, "lab: %v\n", err)
		code = 1
	}
	failedMu.Lock()
	names := append([]string{}, failed...)
	failedMu.Unlock()
	sort.Strings(names)
	r := Report{
		RunID:          runID,
		Passed:         code == 0,
		Changes:        changes,
		FailedTests:    names,
		ModeledSeconds: time.Duration(modeledNanos.Load()).Seconds(),
		RealSeconds:    time.Since(start).Seconds(),
		TimeScale:      timeScale,
		FlakeRate:      flakeRate,
		FlakeSeed:      flakeSeed,
	}
	fmt.Printf("lab: run %s verified %d change(s): modeled %s, real %s (scale %g)\n",
		r.RunID, len(r.Changes),
		time.Duration(r.ModeledSeconds*float64(time.Second)).Round(time.Second),
		time.Duration(r.RealSeconds*float64(time.Second)).Round(time.Millisecond),
		r.TimeScale)
	if path := os.Getenv("LAB_REPORT"); path != "" {
		if err := writeReport(path, r); err != nil {
			fmt.Fprintf(os.Stderr, "lab: write report: %v\n", err)
			code = 1
		}
	}
	os.Exit(code)
}

func writeReport(path string, r Report) error {
	if r.Changes == nil {
		r.Changes = []string{}
	}
	if r.FailedTests == nil {
		r.FailedTests = []string{}
	}
	b, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	return os.WriteFile(path, append(b, '\n'), 0o644)
}
