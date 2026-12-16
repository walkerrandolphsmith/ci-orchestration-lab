package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/walkerrandolphsmith/ci-orchestration-lab/internal/strategy"
)

// sweepOpts is what a sweep varies; every other setting is in base.
type sweepOpts struct {
	base       runOpts
	strategies []string
	rates      []float64
	seeds      []string
	// reports keeps each run's full evidence when set.
	reports string
	out     string
}

// SweepRun is one experiment of a sweep.
type SweepRun struct {
	Name     string  `json:"name"`
	Strategy string  `json:"strategy"`
	Rate     float64 `json:"flake_rate"`
	Seed     string  `json:"flake_seed"`
	Outcome  string  `json:"outcome"`
	Summary  Summary `json:"summary"`
}

// Sweep is the JSON evidence of a sweep.
type Sweep struct {
	// Config holds the settings every run shared.
	Config    Config     `json:"config"`
	Base      string     `json:"base"`
	StartedAt time.Time  `json:"started_at"`
	Runs      []SweepRun `json:"runs"`
}

func parseSweep(args []string) (sweepOpts, error) {
	o := sweepOpts{base: runOpts{cfg: Config{Mode: "local"}}}
	fs := flag.NewFlagSet("sweep", flag.ContinueOnError)
	var strategies, rates, seeds string
	var interval time.Duration
	c := &o.base.cfg
	fs.StringVar(&strategies, "strategies", "nested,batch,serial", "strategies to compare")
	fs.StringVar(&rates, "flake-rates", "0.03,0.06,0.12", "chances that one change's test flakes")
	fs.StringVar(&seeds, "seeds", "s01,s02,s03,s04,s05,s06,s07,s08,s09,s10", "seeds for the flake draws")
	fs.IntVar(&c.Commits, "commits", 32, "commits each run produces")
	fs.DurationVar(&interval, "interval", 500*time.Millisecond, "time between pushes")
	fs.Float64Var(&c.TimeScale, "time-scale", 0.005, "real seconds per modeled second")
	fs.IntVar(&c.Concurrency, "concurrency", 4, "scheduler concurrency")
	fs.IntVar(&c.MaxBatch, "max-batch", 16, "largest shard")
	fs.StringVar(&o.base.source, "source", ".", "git repository whose HEAD every run starts from")
	fs.DurationVar(&o.base.timeout, "timeout", 6*time.Minute, "give up on one run after this long")
	fs.DurationVar(&o.base.debounce, "debounce", 500*time.Millisecond, "receiver debounce")
	fs.StringVar(&o.out, "out", "docs/evidence", "directory for sweep.json and sweep.md")
	fs.StringVar(&o.reports, "reports", "", "also keep every run's report and logs in this directory")
	if err := fs.Parse(args); err != nil {
		return o, err
	}
	if fs.NArg() > 0 {
		return o, fmt.Errorf("unexpected arguments %q: lists are comma-separated", fs.Args())
	}
	c.IntervalSec = interval.Seconds()

	var err error
	if o.strategies, err = list("strategies", strategies); err != nil {
		return o, err
	}
	for _, s := range o.strategies {
		if !strategy.Valid(s) {
			return o, fmt.Errorf("unknown strategy %q", s)
		}
	}
	texts, err := list("flake-rates", rates)
	if err != nil {
		return o, err
	}
	for _, t := range texts {
		r, err := strconv.ParseFloat(t, 64)
		if err != nil || !(r >= 0 && r <= 1) {
			return o, fmt.Errorf("flake rate %q: want a number from 0 to 1", t)
		}
		if slices.Contains(o.rates, r) {
			return o, fmt.Errorf("-flake-rates: %g is listed twice", r)
		}
		o.rates = append(o.rates, r)
	}
	o.seeds, err = list("seeds", seeds)
	return o, err
}

// list splits a comma-separated flag. It refuses repeats, which would count
// one run twice.
func list(name, value string) ([]string, error) {
	var out []string
	for _, v := range strings.Split(value, ",") {
		v = strings.TrimSpace(v)
		if v == "" {
			return nil, fmt.Errorf("-%s: empty entry in %q", name, value)
		}
		if slices.Contains(out, v) {
			return nil, fmt.Errorf("-%s: %q is listed twice", name, v)
		}
		out = append(out, v)
	}
	return out, nil
}

func sweepCmd(args []string) error {
	o, err := parseSweep(args)
	if errors.Is(err, flag.ErrHelp) {
		return nil
	}
	if err != nil {
		return err
	}
	// Each run handles an interrupt for itself and may report it as a
	// timeout, so the sweep has to see the signal too, or it would start the
	// next run.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	reports := o.reports
	if reports == "" {
		if reports, err = os.MkdirTemp("", "lab-sweep-"); err != nil {
			return err
		}
		defer os.RemoveAll(reports)
	}
	sw := Sweep{Config: o.base.cfg, StartedAt: time.Now().UTC()}
	total := len(o.rates) * len(o.seeds) * len(o.strategies)
	// Strategies vary fastest, so the runs being compared are close in time
	// and see about the same machine load.
	for _, rate := range o.rates {
		for _, seed := range o.seeds {
			for _, st := range o.strategies {
				r := o.base
				r.out = reports
				r.cfg.Strategy, r.cfg.FlakeRate, r.cfg.FlakeSeed = st, rate, seed
				// The name prefixes every run id, and the flake draws depend
				// on the run id: keep it stable so a sweep can be repeated.
				r.cfg.Name = fmt.Sprintf("sw-%s-p%g-%s", st, rate, seed)
				r.cfg.Branch = "lab/" + r.cfg.Name
				logf("sweep run %d/%d: %s", len(sw.Runs)+1, total, r.cfg.Name)
				rep, err := run(r)
				if ctx.Err() != nil {
					return errors.New("sweep interrupted, no summary written")
				}
				if err != nil {
					return fmt.Errorf("%s: %w", r.cfg.Name, err)
				}
				// Every run clones HEAD again, and the summary cites one base
				// commit for all of them.
				if sw.Base == "" {
					sw.Base = rep.Base
				} else if rep.Base != sw.Base {
					return fmt.Errorf("%s ran from commit %s, but the sweep started at %s: HEAD moved, no summary written", r.cfg.Name, short(rep.Base), short(sw.Base))
				}
				sw.Runs = append(sw.Runs, SweepRun{Name: r.cfg.Name, Strategy: st, Rate: rate, Seed: seed, Outcome: rep.Outcome, Summary: rep.Summary})
			}
		}
	}
	return writeSweep(o.out, sw)
}

func writeSweep(out string, sw Sweep) error {
	if err := os.MkdirAll(out, 0o755); err != nil {
		return err
	}
	b, err := json.MarshalIndent(sw, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(out, "sweep.json"), append(b, '\n'), 0o644); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(out, "sweep.md"), []byte(sweepMarkdown(sw)), 0o644); err != nil {
		return err
	}
	logf("wrote %s", filepath.Join(out, "sweep.{json,md}"))
	return nil
}

// setting adds up the runs of one strategy at one flake rate.
type setting struct {
	Strategy                           string
	Rate                               float64
	Runs, Completed, Stalled, TimedOut int
	// Verified is the median over every run. The other medians cover only
	// the runs that verified every commit: a stalled run has no time to
	// verify them all.
	Verified                   float64
	TimeSec, MinSec, MaxSec    float64
	PipelineRuns, RunnerModSec float64
}

// settings groups the runs by flake rate and strategy, in the order each was
// first run.
func settings(runs []SweepRun) []setting {
	type key struct {
		rate     float64
		strategy string
	}
	var keys []key
	groups := map[key][]SweepRun{}
	for _, r := range runs {
		k := key{r.Rate, r.Strategy}
		if _, ok := groups[k]; !ok {
			keys = append(keys, k)
		}
		groups[k] = append(groups[k], r)
	}
	var out []setting
	for _, k := range keys {
		s := setting{Strategy: k.strategy, Rate: k.rate, Runs: len(groups[k])}
		var verified, times, pipeline, runner []float64
		for _, r := range groups[k] {
			verified = append(verified, float64(r.Summary.Verified))
			switch r.Outcome {
			case outcomeVerified:
				s.Completed++
				times = append(times, r.Summary.TimeToVerifySec)
				pipeline = append(pipeline, float64(r.Summary.Runs))
				runner = append(runner, r.Summary.RunnerModeledSec)
			case outcomeStalled:
				s.Stalled++
			default:
				s.TimedOut++
			}
		}
		s.Verified = median(verified)
		if len(times) > 0 {
			s.TimeSec, s.MinSec, s.MaxSec = median(times), slices.Min(times), slices.Max(times)
			s.PipelineRuns, s.RunnerModSec = median(pipeline), median(runner)
		}
		out = append(out, s)
	}
	return out
}

func median(v []float64) float64 {
	if len(v) == 0 {
		return 0
	}
	s := slices.Sorted(slices.Values(v))
	return (s[(len(s)-1)/2] + s[len(s)/2]) / 2
}

func sweepMarkdown(sw Sweep) string {
	var b strings.Builder
	c := sw.Config
	b.WriteString("# Seed sweep\n\n")
	fmt.Fprintf(&b, "Generated by `go run ./cmd/experiment sweep` on %s, from base commit `%s`.\n\n", sw.StartedAt.Format("2006-01-02"), short(sw.Base))
	fmt.Fprintf(&b, "Every run is a local experiment: %d commits, one push every %.1fs, time scale %g, concurrency %d, largest shard %d. ",
		c.Commits, c.IntervalSec, c.TimeScale, c.Concurrency, c.MaxBatch)
	b.WriteString("Times, pipeline runs and runner time are medians over the runs that verified every commit, so they leave out the other runs.\n\n")
	b.WriteString("## By setting\n\n")
	b.WriteString("| Flake rate | Strategy | Verified every commit | Stalled | Timed out | Commits verified, median | Time to verify every commit, median (range) | Pipeline runs, median | Runner time, median (modeled) |\n|---|---|---|---|---|---|---|---|---|\n")
	for _, s := range settings(sw.Runs) {
		times, pipeline, runner := "none finished", "-", "-"
		if s.Completed > 0 {
			times = fmt.Sprintf("%.1fs (%.1f to %.1f)", s.TimeSec, s.MinSec, s.MaxSec)
			pipeline, runner = fmt.Sprintf("%g", s.PipelineRuns), secs(s.RunnerModSec)
		}
		fmt.Fprintf(&b, "| %g | %s | %d of %d | %d | %d | %g of %d | %s | %s | %s |\n",
			s.Rate, s.Strategy, s.Completed, s.Runs, s.Stalled, s.TimedOut, s.Verified, c.Commits, times, pipeline, runner)
	}
	b.WriteString("\n## Every run\n\n| Run | Outcome | Verified | Rounds | Pipeline runs (failed, error) | Fallbacks | Rounds with no pass | Time to last verification (real) | Runner time (modeled) |\n|---|---|---|---|---|---|---|---|---|\n")
	for _, r := range sw.Runs {
		s := r.Summary
		fmt.Fprintf(&b, "| `%s` | %s | %d | %d | %d (%d, %d) | %d | %d | %.1fs | %s |\n",
			r.Name, r.Outcome, s.Verified, s.Rounds, s.Runs, s.RunsFailed, s.RunsError, s.Fallbacks, s.RoundsNoneGreen, s.TimeToVerifySec, secs(s.RunnerModeledSec))
	}
	return b.String()
}
