package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/walkerrandolphsmith/ci-orchestration-lab/internal/protocol"
	"github.com/walkerrandolphsmith/ci-orchestration-lab/internal/store"
	"github.com/walkerrandolphsmith/ci-orchestration-lab/internal/strategy"
)

// Summary holds the numbers the README cites.
type Summary struct {
	Commits         int `json:"commits"`
	Verified        int `json:"verified"`
	Rounds          int `json:"rounds"`
	Runs            int `json:"runs"`
	RunsPassed      int `json:"runs_passed"`
	RunsFailed      int `json:"runs_failed"`
	RunsError       int `json:"runs_error"`
	Fallbacks       int `json:"fallbacks"`
	RoundsNoneGreen int `json:"rounds_none_passed"`
	PeakRunning     int `json:"peak_running"`
	// PushSpanSec is from the first push to the last push.
	PushSpanSec float64 `json:"push_span_seconds"`
	// TimeToVerifySec is from the first push to the moment the last commit
	// was verified.
	TimeToVerifySec float64 `json:"time_to_verify_seconds"`
	// Latency is from a commit's push to its verification.
	LatencyMeanSec float64 `json:"latency_mean_seconds"`
	LatencyP50Sec  float64 `json:"latency_p50_seconds"`
	LatencyMaxSec  float64 `json:"latency_max_seconds"`
	// RunnerRealSec adds up the real time of every run.
	RunnerRealSec float64 `json:"runner_real_seconds"`
	// RunnerModeledSec adds up the modeled time of every run.
	RunnerModeledSec float64 `json:"runner_modeled_seconds"`
	// ModeledTimeToVerifySec replays the rounds with each run at its
	// modeled duration and each push at its modeled time.
	ModeledTimeToVerifySec float64 `json:"modeled_time_to_verify_seconds"`
	ModeledPushSpanSec     float64 `json:"modeled_push_span_seconds"`
}

func summarize(r Report) Summary {
	st := r.State
	s := Summary{Commits: len(r.Pushed), Rounds: len(st.Rounds), PeakRunning: r.Runs.PeakRunning}
	if len(r.Pushed) == 0 {
		return s
	}
	first := r.Pushed[0].PushedAt
	s.PushSpanSec = r.Pushed[len(r.Pushed)-1].PushedAt.Sub(first).Seconds()
	if r.Config.TimeScale > 0 {
		s.ModeledPushSpanSec = s.PushSpanSec / r.Config.TimeScale
	}
	pushedAt := map[string]time.Time{}
	for _, p := range r.Pushed {
		pushedAt[p.SHA] = p.PushedAt
	}
	var lat []float64
	var last time.Time
	for _, c := range st.Commits {
		if c.Status != store.CommitVerified {
			continue
		}
		s.Verified++
		at, ok := pushedAt[c.SHA]
		if !ok {
			at = c.ReceivedAt
		}
		lat = append(lat, c.VerifiedAt.Sub(at).Seconds())
		if c.VerifiedAt.After(last) {
			last = c.VerifiedAt
		}
	}
	if !last.IsZero() {
		s.TimeToVerifySec = last.Sub(first).Seconds()
	}
	if len(lat) > 0 {
		sort.Float64s(lat)
		var sum float64
		for _, v := range lat {
			sum += v
		}
		s.LatencyMeanSec = sum / float64(len(lat))
		s.LatencyP50Sec = lat[len(lat)/2]
		s.LatencyMaxSec = lat[len(lat)-1]
	}
	for _, rd := range st.Rounds {
		if rd.Fallback {
			s.Fallbacks++
		}
		if rd.Decided() && rd.Verified == 0 {
			s.RoundsNoneGreen++
		}
		for _, sh := range rd.Shards {
			s.Runs++
			switch sh.Status {
			case protocol.StatusPassed:
				s.RunsPassed++
			case protocol.StatusFailed:
				s.RunsFailed++
			case protocol.StatusError:
				s.RunsError++
			}
			if sh.Result != nil {
				s.RunnerRealSec += sh.Result.RealSeconds
				s.RunnerModeledSec += sh.Result.ModeledSeconds
			}
		}
	}
	s.ModeledTimeToVerifySec = modeledReplay(r, first)
	return s
}

// modeledReplay replays the rounds in modeled time. A round starts when
// the round before it has ended and the newest commit it tests has been
// pushed (in modeled time). It lasts as long as its longest run's modeled
// duration, which holds while the scheduler can run every shard of a round
// at once. It returns when the last verifying round ended.
func modeledReplay(r Report, first time.Time) float64 {
	if r.Config.TimeScale <= 0 {
		return 0
	}
	pushedAt := map[string]time.Time{}
	for _, p := range r.Pushed {
		pushedAt[p.SHA] = p.PushedAt
	}
	var end, lastVerified float64
	for _, rd := range r.State.Rounds {
		if !rd.Decided() || len(rd.Shards) == 0 {
			continue
		}
		var arrival float64
		var longest float64
		for _, sh := range rd.Shards {
			if at, ok := pushedAt[sh.Target]; ok {
				if a := at.Sub(first).Seconds() / r.Config.TimeScale; a > arrival {
					arrival = a
				}
			}
			if sh.Result != nil && sh.Result.ModeledSeconds > longest {
				longest = sh.Result.ModeledSeconds
			}
		}
		start := max(end, arrival)
		end = start + longest
		if rd.Verified > 0 {
			lastVerified = end
		}
	}
	return lastVerified
}

func writeEvidence(o runOpts, r Report) error {
	if err := os.MkdirAll(o.out, 0o755); err != nil {
		return err
	}
	scrub := scrubber(o)
	b, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	base := filepath.Join(o.out, r.Config.Name)
	if err := os.WriteFile(base+".json", []byte(scrub(string(b))+"\n"), 0o644); err != nil {
		return err
	}
	if err := os.WriteFile(base+".md", []byte(scrub(markdown(r))), 0o644); err != nil {
		return err
	}
	var logs strings.Builder
	for _, name := range []string{"receiver", "scheduler", "forward"} {
		data, err := os.ReadFile(filepath.Join(o.work, name+".log"))
		if err != nil {
			continue
		}
		fmt.Fprintf(&logs, "==> %s.log <==\n%s\n", name, data)
	}
	if err := os.WriteFile(base+".log", []byte(scrub(logs.String())), 0o644); err != nil {
		return err
	}
	if r.Config.Mode == "local" {
		var runs strings.Builder
		for _, rd := range r.State.Rounds {
			for _, sh := range rd.Shards {
				data, err := os.ReadFile(filepath.Join(o.work, "runs", sh.RunID+".log"))
				if err != nil {
					continue
				}
				fmt.Fprintf(&runs, "==> %s (round %d, %s, %s) <==\n%s\n", sh.RunID, rd.ID, plural(sh.Size, "commit"), sh.Status, data)
			}
		}
		if err := os.WriteFile(base+"-runs.log", []byte(scrub(runs.String())), 0o644); err != nil {
			return err
		}
	}
	logf("wrote %s.{json,md,log}", base)
	return nil
}

func scrubber(o runOpts) func(string) string {
	var pairs []string
	if o.work != "" {
		pairs = append(pairs, o.work, "$WORK")
		if real, err := filepath.EvalSymlinks(o.work); err == nil && real != o.work {
			pairs = append(pairs, real, "$WORK")
		}
	}
	if src, err := filepath.Abs(o.source); err == nil {
		pairs = append(pairs, src, "$SOURCE")
	}
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		pairs = append(pairs, home, "~")
	}
	rep := strings.NewReplacer(pairs...)
	return rep.Replace
}

func secs(v float64) string {
	if v >= 3600 {
		return fmt.Sprintf("%.1fh", v/3600)
	}
	if v >= 120 {
		return fmt.Sprintf("%.1fmin", v/60)
	}
	return fmt.Sprintf("%.1fs", v)
}

func plural(n int, word string) string {
	if n == 1 {
		return "1 " + word
	}
	return fmt.Sprintf("%d %ss", n, word)
}

func short(sha string) string {
	if len(sha) > 7 {
		return sha[:7]
	}
	return sha
}

func markdown(r Report) string {
	var b strings.Builder
	c, s := r.Config, r.Summary
	first := r.StartedAt
	if len(r.Pushed) > 0 {
		first = r.Pushed[0].PushedAt
	}
	off := func(t time.Time) string {
		if t.IsZero() {
			return ""
		}
		d := t.Sub(first).Seconds()
		if d > -0.05 && d < 0 {
			d = 0
		}
		return fmt.Sprintf("%+.1fs", d)
	}

	fmt.Fprintf(&b, "# Experiment %s\n\n", c.Name)
	fmt.Fprintf(&b, "Generated by `go run ./cmd/experiment run` on %s. Outcome: **%s**.\n\n", r.StartedAt.Format("2006-01-02"), r.Outcome)
	b.WriteString("| Setting | Value |\n|---|---|\n")
	fmt.Fprintf(&b, "| Mode | %s |\n| Strategy | %s |\n| Branch | `%s` |\n| Base commit | `%s` |\n", c.Mode, c.Strategy, c.Branch, short(r.Base))
	fmt.Fprintf(&b, "| Commits | %d, one push every %.1fs |\n", c.Commits, c.IntervalSec)
	if c.Broken > 0 {
		fmt.Fprintf(&b, "| Really broken | commit %d, fixed by commit %d |\n", c.Broken, c.Fix)
	}
	fmt.Fprintf(&b, "| Flake rate | %g per change test, seed `%s` |\n", c.FlakeRate, c.FlakeSeed)
	fmt.Fprintf(&b, "| Time scale | %g real seconds per modeled second |\n", c.TimeScale)
	fmt.Fprintf(&b, "| Scheduler | %s executor, concurrency %d |\n", r.Runs.Executor, c.Concurrency)
	if c.Strategy != strategy.Serial {
		fmt.Fprintf(&b, "| Largest shard | %d commits |\n", c.MaxBatch)
	}
	b.WriteString("\n## Summary\n\n| Measure | Value |\n|---|---|\n")
	fmt.Fprintf(&b, "| Commits verified | %d of %d |\n", s.Verified, s.Commits)
	fmt.Fprintf(&b, "| Time to verify every commit (real) | %s |\n", secs(s.TimeToVerifySec))
	fmt.Fprintf(&b, "| Time from first to last push (real) | %s |\n", secs(s.PushSpanSec))
	fmt.Fprintf(&b, "| Push to verified, per commit (real) | mean %s, median %s, max %s |\n", secs(s.LatencyMeanSec), secs(s.LatencyP50Sec), secs(s.LatencyMaxSec))
	fmt.Fprintf(&b, "| Rounds | %d |\n", s.Rounds)
	fmt.Fprintf(&b, "| Pipeline runs | %d (%d passed, %d failed, %d error) |\n", s.Runs, s.RunsPassed, s.RunsFailed, s.RunsError)
	fmt.Fprintf(&b, "| Fallbacks to a smaller shard | %d |\n", s.Fallbacks)
	fmt.Fprintf(&b, "| Rounds in which no shard passed | %d |\n", s.RoundsNoneGreen)
	fmt.Fprintf(&b, "| Most runs at once | %d |\n", s.PeakRunning)
	fmt.Fprintf(&b, "| Runner time, all runs added up | %s real, %s modeled |\n", secs(s.RunnerRealSec), secs(s.RunnerModeledSec))
	if c.Mode == "local" {
		fmt.Fprintf(&b, "| Time to verify every commit (modeled replay) | %s, for pushes over %s |\n", secs(s.ModeledTimeToVerifySec), secs(s.ModeledPushSpanSec))
	}

	b.WriteString("\n## Rounds\n\n")
	b.WriteString("Each shard is one pipeline run at the shard's last commit, against the verified-green commit the round started from.\n\n")
	b.WriteString("| Round | Planned | Base | Pending | Shards (commits: result, real, modeled) | Verified | Fallback |\n|---|---|---|---|---|---|---|\n")
	for _, rd := range r.State.Rounds {
		var parts []string
		for _, sh := range rd.Shards {
			p := fmt.Sprintf("%d: %s", sh.Size, sh.Status)
			if sh.Result != nil {
				p += fmt.Sprintf(", %s, %s", secs(sh.Result.RealSeconds), secs(sh.Result.ModeledSeconds))
				if strings.HasPrefix(sh.Result.URL, "https://") {
					p = fmt.Sprintf("[%s](%s)", p, sh.Result.URL)
				}
			}
			parts = append(parts, p)
		}
		fb := ""
		if rd.Fallback {
			fb = "yes"
		}
		fmt.Fprintf(&b, "| %d | %s | `%s` | %d | %s | %d | %s |\n", rd.ID, off(rd.PlannedAt), short(rd.Base), rd.Pending, strings.Join(parts, "<br>"), rd.Verified, fb)
	}

	b.WriteString("\n## Fallback events\n\n")
	n := 0
	for _, d := range r.State.Decisions {
		if d.Kind == store.KindFallback {
			n++
			fmt.Fprintf(&b, "- Round %d, %s: %s.\n", d.Round, off(d.At), d.Reason)
		}
	}
	if n == 0 {
		b.WriteString("None.\n")
	}

	b.WriteString("\n## Failed runs\n\n")
	n = 0
	for _, rd := range r.State.Rounds {
		for _, sh := range rd.Shards {
			if sh.Status == protocol.StatusPassed || sh.Result == nil {
				continue
			}
			n++
			why := strings.Join(sh.Result.FailedTests, ", ")
			if sh.Result.Error != "" {
				why = sh.Result.Error
			}
			link := sh.RunID
			if strings.HasPrefix(sh.Result.URL, "https://") {
				link = fmt.Sprintf("[%s](%s)", sh.RunID, sh.Result.URL)
			}
			fmt.Fprintf(&b, "- %s (%s, %s): %s\n", link, plural(sh.Size, "commit"), sh.Status, why)
		}
	}
	if n == 0 {
		b.WriteString("None.\n")
	}

	b.WriteString("\n## Commits\n\n| # | Commit | Kind | Pushed | Verified | By run |\n|---|---|---|---|---|---|\n")
	byS := map[string]store.Commit{}
	for _, cm := range r.State.Commits {
		byS[cm.SHA] = cm
	}
	for _, p := range r.Pushed {
		cm := byS[p.SHA]
		fmt.Fprintf(&b, "| %d | `%s` | %s | %s | %s | %s |\n", p.Seq, short(p.SHA), p.Kind, off(p.PushedAt), off(cm.VerifiedAt), cm.VerifiedBy)
	}

	b.WriteString("\n## Decision log\n\nEvery decision the receiver took, with its reason, from its state file.\n\n")
	for _, d := range r.State.Decisions {
		round := ""
		if d.Round > 0 {
			round = fmt.Sprintf(" round %d", d.Round)
		}
		fmt.Fprintf(&b, "- `%s`%s **%s**: %s\n", off(d.At), round, d.Kind, d.Reason)
	}
	return b.String()
}
