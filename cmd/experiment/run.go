package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/walkerrandolphsmith/ci-orchestration-lab/internal/scheduler"
	"github.com/walkerrandolphsmith/ci-orchestration-lab/internal/store"
	"github.com/walkerrandolphsmith/ci-orchestration-lab/internal/strategy"
	"github.com/walkerrandolphsmith/ci-orchestration-lab/internal/webhook"
)

// Config is an experiment's settings. It is written into the report.
type Config struct {
	Name        string  `json:"name"`
	Mode        string  `json:"mode"`
	Strategy    string  `json:"strategy"`
	Branch      string  `json:"branch"`
	Commits     int     `json:"commits"`
	IntervalSec float64 `json:"interval_seconds"`
	Broken      int     `json:"broken_commit,omitempty"`
	Fix         int     `json:"fix_commit,omitempty"`
	FlakeRate   float64 `json:"flake_rate"`
	FlakeSeed   string  `json:"flake_seed"`
	TimeScale   float64 `json:"time_scale"`
	Concurrency int     `json:"concurrency"`
	MaxBatch    int     `json:"max_batch"`
	GitHubRepo  string  `json:"github_repo,omitempty"`
}

// Pushed records when the driver pushed one commit.
type Pushed struct {
	Seq      int       `json:"seq"`
	SHA      string    `json:"sha"`
	Kind     string    `json:"kind"`
	PushedAt time.Time `json:"pushed_at"`
}

// Report is the JSON evidence of one experiment.
type Report struct {
	Config     Config             `json:"config"`
	Base       string             `json:"base"`
	StartedAt  time.Time          `json:"started_at"`
	FinishedAt time.Time          `json:"finished_at"`
	Outcome    string             `json:"outcome"`
	Pushed     []Pushed           `json:"pushed"`
	Summary    Summary            `json:"summary"`
	State      store.State        `json:"state"`
	Runs       scheduler.Snapshot `json:"runs"`
}

type runOpts struct {
	cfg       Config
	source    string
	work      string
	out       string
	timeout   time.Duration
	keepWork  bool
	forward   bool
	remote    string
	debounce  time.Duration
	logPrefix string
}

func runCmd(args []string) error {
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	var o runOpts
	var interval time.Duration
	fs.StringVar(&o.cfg.Name, "name", "", "experiment name; names the evidence files (default <mode>-<strategy>)")
	fs.StringVar(&o.cfg.Mode, "mode", "local", "local or github")
	fs.StringVar(&o.cfg.Strategy, "strategy", strategy.Nested, "nested, batch or serial")
	fs.StringVar(&o.cfg.Branch, "branch", "", "orchestrated branch (default lab/<name>); must start with lab/")
	fs.IntVar(&o.cfg.Commits, "commits", 24, "commits to produce")
	fs.DurationVar(&interval, "interval", 1500*time.Millisecond, "time between pushes")
	fs.IntVar(&o.cfg.Broken, "broken", 0, "make commit N really broken (0: none)")
	fs.IntVar(&o.cfg.Fix, "fix", 0, "make commit N fix the broken commit (0: none)")
	fs.Float64Var(&o.cfg.FlakeRate, "flake-rate", 0.05, "chance that one change's test flakes")
	fs.StringVar(&o.cfg.FlakeSeed, "flake-seed", "lab", "seed for the flake draws")
	fs.Float64Var(&o.cfg.TimeScale, "time-scale", 0.005, "real seconds per modeled second")
	fs.IntVar(&o.cfg.Concurrency, "concurrency", 4, "scheduler concurrency")
	fs.IntVar(&o.cfg.MaxBatch, "max-batch", 16, "largest shard")
	fs.StringVar(&o.cfg.GitHubRepo, "github-repo", "walkerrandolphsmith/ci-orchestration-lab", "github mode: owner/name")
	fs.StringVar(&o.source, "source", ".", "git repository whose HEAD the orchestrated branch starts from")
	fs.StringVar(&o.work, "work", "", "scratch directory (default a new temporary directory)")
	fs.StringVar(&o.out, "out", "docs/evidence", "evidence directory")
	fs.DurationVar(&o.timeout, "timeout", 30*time.Minute, "give up after this long")
	fs.BoolVar(&o.keepWork, "keep", false, "keep the scratch directory")
	fs.BoolVar(&o.forward, "forward", true, "github mode: run gh webhook forward")
	fs.DurationVar(&o.debounce, "debounce", 500*time.Millisecond, "receiver debounce")
	fs.Parse(args)

	o.cfg.IntervalSec = interval.Seconds()
	if o.cfg.Name == "" {
		o.cfg.Name = o.cfg.Mode + "-" + o.cfg.Strategy
	}
	if o.cfg.Branch == "" {
		o.cfg.Branch = "lab/" + o.cfg.Name
	}
	if !strings.HasPrefix(o.cfg.Branch, "lab/") {
		return fmt.Errorf("branch %q: experiment branches must start with lab/ so main is never touched", o.cfg.Branch)
	}
	if !strategy.Valid(o.cfg.Strategy) {
		return fmt.Errorf("unknown strategy %q", o.cfg.Strategy)
	}
	if o.cfg.Mode != "local" && o.cfg.Mode != "github" {
		return fmt.Errorf("unknown mode %q", o.cfg.Mode)
	}
	if (o.cfg.Broken == 0) != (o.cfg.Fix == 0) || (o.cfg.Fix != 0 && o.cfg.Fix <= o.cfg.Broken) {
		return errors.New("-broken and -fix go together, and the fix comes after the broken commit")
	}
	_, err := run(o)
	return err
}

type proc struct {
	name string
	cmd  *exec.Cmd
	log  string
	done chan struct{}
}

// launch starts cmd in its own process group, so that a signal reaches every
// process it spawns. gh runs an extension as a child process and does not
// pass SIGINT on to it. WaitDelay stops Wait from blocking on an output pipe
// that a leftover child still holds open. Only the goroutine here calls Wait.
func launch(name, log string, cmd *exec.Cmd, after func()) (*proc, error) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.WaitDelay = 5 * time.Second
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	p := &proc{name: name, cmd: cmd, log: log, done: make(chan struct{})}
	go func() {
		cmd.Wait()
		after()
		close(p.done)
	}()
	return p, nil
}

// stop sends SIGINT to the process group, so gh webhook forward deletes its
// hook, and waits for the whole group to exit. It sends SIGKILL to the group
// if the processes do not exit in time.
func (p *proc) stop() {
	if p == nil {
		return
	}
	pgid := p.cmd.Process.Pid
	syscall.Kill(-pgid, syscall.SIGINT)
	if !p.wait(pgid, 15*time.Second) {
		logf("%s did not exit after SIGINT, sending SIGKILL", p.name)
		syscall.Kill(-pgid, syscall.SIGKILL)
		if !p.wait(pgid, 10*time.Second) {
			logf("%s did not exit after SIGKILL", p.name)
		}
	}
}

// wait reports whether the process and every member of its group exited
// before the timeout.
func (p *proc) wait(pgid int, timeout time.Duration) bool {
	deadline := time.After(timeout)
	select {
	case <-p.done:
	case <-deadline:
		return false
	}
	for syscall.Kill(-pgid, 0) == nil {
		select {
		case <-deadline:
			return false
		case <-time.After(100 * time.Millisecond):
		}
	}
	return true
}

// run does one experiment, writes its evidence to o.out and returns the
// report.
func run(o runOpts) (Report, error) {
	// The children run in their own process groups, so a terminal interrupt
	// does not reach them. Cancel the context instead, so the deferred stops
	// run and the temporary webhook is deleted.
	sigCtx, stopSignals := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSignals()
	ctx, cancel := context.WithTimeout(sigCtx, o.timeout)
	defer cancel()

	source, err := filepath.Abs(o.source)
	if err != nil {
		return Report{}, err
	}
	if o.work == "" {
		if o.work, err = os.MkdirTemp("", "lab-experiment-"); err != nil {
			return Report{}, err
		}
	}
	if o.work, err = filepath.Abs(o.work); err != nil {
		return Report{}, err
	}
	if !o.keepWork {
		defer os.RemoveAll(o.work)
	}
	logf("work directory %s", o.work)

	repo := filepath.Join(o.work, "repo")
	if err := sh(ctx, "", "git", "clone", "--quiet", "--no-local", source, repo); err != nil {
		return Report{}, err
	}
	// Build the services from the clone, so they match the base commit.
	bin := filepath.Join(o.work, "bin")
	for _, c := range []string{"receiver", "scheduler"} {
		if err := sh(ctx, repo, "go", "build", "-o", filepath.Join(bin, c), "./cmd/"+c); err != nil {
			return Report{}, fmt.Errorf("build %s: %w", c, err)
		}
	}
	if err := git(ctx, repo, "checkout", "--quiet", "-B", o.cfg.Branch); err != nil {
		return Report{}, err
	}
	if left, _ := filepath.Glob(filepath.Join(repo, "subject/changes/*.txt")); len(left) > 0 {
		return Report{}, fmt.Errorf("source has change files already: %v", left)
	}
	base, err := gitOut(ctx, repo, "rev-parse", "HEAD")
	if err != nil {
		return Report{}, err
	}

	secretBytes := make([]byte, 24)
	rand.Read(secretBytes)
	secret := hex.EncodeToString(secretBytes)
	recvAddr, schedAddr := freeAddr(), freeAddr()
	knobs := []string{
		fmt.Sprintf("LAB_TIME_SCALE=%g", o.cfg.TimeScale),
		fmt.Sprintf("LAB_FLAKE_RATE=%g", o.cfg.FlakeRate),
		"LAB_FLAKE_SEED=" + o.cfg.FlakeSeed,
	}

	if o.cfg.Mode == "github" {
		o.remote = "https://github.com/" + o.cfg.GitHubRepo + ".git"
		if err := git(ctx, repo, "remote", "set-url", "origin", o.remote); err != nil {
			return Report{}, err
		}
		// Start from a fresh branch so the first push creates it.
		if out, _ := gitOut(ctx, repo, "ls-remote", "--heads", "origin", o.cfg.Branch); out != "" {
			logf("deleting the old remote branch %s", o.cfg.Branch)
			if err := git(ctx, repo, "push", "--quiet", "origin", "--delete", o.cfg.Branch); err != nil {
				return Report{}, err
			}
		}
	}

	schedArgs := []string{"-addr", schedAddr, "-concurrency", fmt.Sprint(o.cfg.Concurrency)}
	if o.cfg.Mode == "local" {
		schedArgs = append(schedArgs, "-executor", "local", "-repo", repo, "-scratch", filepath.Join(o.work, "worktrees"), "-log-dir", filepath.Join(o.work, "runs"))
	} else {
		schedArgs = append(schedArgs, "-executor", "github", "-github-repo", o.cfg.GitHubRepo, "-ref", o.cfg.Branch, "-poll", "5s")
	}
	sched, err := start(o.work, "scheduler", filepath.Join(bin, "scheduler"), schedArgs, knobs)
	if err != nil {
		return Report{}, err
	}
	defer sched.stop()
	recv, err := start(o.work, "receiver", filepath.Join(bin, "receiver"), []string{
		"-addr", recvAddr, "-branch", o.cfg.Branch, "-strategy", o.cfg.Strategy,
		"-max-batch", fmt.Sprint(o.cfg.MaxBatch), "-store", filepath.Join(o.work, "receiver-state.json"),
		"-scheduler", "http://" + schedAddr, "-run-prefix", o.cfg.Name, "-debounce", o.debounce.String(),
	}, []string{"LAB_WEBHOOK_SECRET=" + secret})
	if err != nil {
		return Report{}, err
	}
	defer recv.stop()
	for _, a := range []string{schedAddr, recvAddr} {
		if err := waitHealthy(ctx, "http://"+a+"/healthz"); err != nil {
			return Report{}, err
		}
	}

	var fwd *proc
	if o.cfg.Mode == "github" && o.forward {
		fwd, err = startForward(ctx, o.work, o.cfg.GitHubRepo, "http://"+recvAddr+"/webhook", secret)
		if err != nil {
			return Report{}, err
		}
		defer fwd.stop()
	}

	rep := Report{Config: o.cfg, Base: base, StartedAt: time.Now().UTC()}
	if o.cfg.Mode == "github" {
		// Create the branch at the base commit. The push event sets the
		// starting verified-green point.
		if err := git(ctx, repo, "push", "--quiet", "origin", "HEAD:refs/heads/"+o.cfg.Branch); err != nil {
			return Report{}, err
		}
		if err := waitGreen(ctx, recvAddr); err != nil {
			return Report{}, fmt.Errorf("the branch creation webhook never arrived: %w", err)
		}
	}

	prev := base
	for i := 1; i <= o.cfg.Commits; i++ {
		kind := "ok"
		switch i {
		case o.cfg.Broken:
			kind = "broken"
		case o.cfg.Fix:
			kind = "fix"
		}
		sha, msg, err := commitChange(ctx, repo, i, kind, o.cfg.Broken)
		if err != nil {
			return Report{}, err
		}
		if o.cfg.Mode == "local" {
			if err := deliverPush(ctx, recvAddr, secret, o.cfg.Branch, prev, sha, msg); err != nil {
				return Report{}, err
			}
		} else if err := git(ctx, repo, "push", "--quiet", "origin", "HEAD:refs/heads/"+o.cfg.Branch); err != nil {
			return Report{}, err
		}
		rep.Pushed = append(rep.Pushed, Pushed{Seq: i, SHA: sha, Kind: kind, PushedAt: time.Now().UTC()})
		logf("pushed %d/%d %s (%s)", i, o.cfg.Commits, sha[:7], kind)
		prev = sha
		if i < o.cfg.Commits {
			select {
			case <-ctx.Done():
				return Report{}, ctx.Err()
			case <-time.After(time.Duration(o.cfg.IntervalSec * float64(time.Second))):
			}
		}
	}

	rep.Outcome = waitDone(ctx, recvAddr, o.cfg.Commits)
	rep.FinishedAt = time.Now().UTC()
	logf("outcome: %s", rep.Outcome)
	if err := getJSON("http://"+recvAddr+"/state", &rep.State); err != nil {
		return Report{}, err
	}
	if err := getJSON("http://"+schedAddr+"/runs", &rep.Runs); err != nil {
		return Report{}, err
	}
	fwd.stop()
	recv.stop()
	sched.stop()
	rep.Summary = summarize(rep)
	return rep, writeEvidence(o, rep)
}

// httpClient talks to the local receiver and scheduler. The timeout keeps a
// stuck service from hanging the experiment.
var httpClient = &http.Client{Timeout: 10 * time.Second}

func logf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "experiment: "+format+"\n", args...)
}

func freeAddr() string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		panic(err)
	}
	defer l.Close()
	return l.Addr().String()
}

func start(work, name, path string, args, env []string) (*proc, error) {
	logPath := filepath.Join(work, name+".log")
	f, err := os.Create(logPath)
	if err != nil {
		return nil, err
	}
	cmd := exec.Command(path, args...)
	cmd.Env = append(os.Environ(), env...)
	cmd.Stdout, cmd.Stderr = f, f
	p, err := launch(name, logPath, cmd, func() { f.Close() })
	if err != nil {
		f.Close()
		return nil, err
	}
	return p, nil
}

// startForward runs gh webhook forward and waits until it says it is
// forwarding. The extension creates a temporary webhook on the repository
// and deletes it when it exits.
func startForward(ctx context.Context, work, repo, url, secret string) (*proc, error) {
	logPath := filepath.Join(work, "forward.log")
	f, err := os.Create(logPath)
	if err != nil {
		return nil, err
	}
	cmd := exec.Command("gh", "webhook", "forward", "--repo="+repo, "--events=push", "--url="+url, "--secret="+secret)
	pr, pw := io.Pipe()
	cmd.Stdout, cmd.Stderr = io.MultiWriter(f, pw), io.MultiWriter(f, pw)
	p, err := launch("forward", logPath, cmd, func() { pw.Close(); f.Close() })
	if err != nil {
		f.Close()
		return nil, err
	}
	ready := make(chan struct{})
	go func() {
		s := bufio.NewScanner(pr)
		once := false
		for s.Scan() {
			if !once && strings.Contains(strings.ToLower(s.Text()), "forwarding") {
				once = true
				close(ready)
			}
		}
	}()
	select {
	case <-ready:
		// Give GitHub a moment to activate the hook.
		time.Sleep(3 * time.Second)
		return p, nil
	case <-time.After(60 * time.Second):
		p.stop()
		b, _ := os.ReadFile(logPath)
		return nil, fmt.Errorf("gh webhook forward did not start: %s", b)
	case <-ctx.Done():
		p.stop()
		return nil, ctx.Err()
	}
}

func waitHealthy(ctx context.Context, url string) error {
	for i := 0; i < 100; i++ {
		resp, err := httpClient.Get(url)
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == 200 {
				return nil
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
	return fmt.Errorf("%s never answered", url)
}

func waitGreen(ctx context.Context, addr string) error {
	deadline := time.Now().Add(2 * time.Minute)
	for time.Now().Before(deadline) {
		var st store.State
		if err := getJSON("http://"+addr+"/state", &st); err == nil && st.Green != "" {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
	return errors.New("timed out")
}

// The ways a run can end, as written in the reports.
const (
	outcomeVerified = "all verified"
	outcomeStalled  = "stalled"
	outcomeTimedOut = "timed out"
)

// waitDone polls the receiver until every commit is verified, or it has
// stalled with nothing in flight, or the context ends.
func waitDone(ctx context.Context, addr string, commits int) string {
	for {
		var st store.State
		if err := getJSON("http://"+addr+"/state", &st); err == nil && len(st.Commits) >= commits {
			if len(st.Pending()) == 0 && st.Current() == nil {
				return outcomeVerified
			}
			if st.Stalled && st.Current() == nil {
				return outcomeStalled
			}
		}
		select {
		case <-ctx.Done():
			return outcomeTimedOut
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func getJSON(url string, v any) error {
	resp, err := httpClient.Get(url)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return fmt.Errorf("GET %s: %s", url, resp.Status)
	}
	return json.NewDecoder(resp.Body).Decode(v)
}

func commitChange(ctx context.Context, repo string, i int, kind string, broken int) (sha, msg string, err error) {
	id := fmt.Sprintf("c%04d", i)
	body := fmt.Sprintf("id=%s\nkind=%s\n", id, kind)
	msg = fmt.Sprintf("change %s", id)
	switch kind {
	case "broken":
		msg += ": really broken (breaks the settlement total)"
	case "fix":
		body += fmt.Sprintf("fixes=c%04d\n", broken)
		msg += fmt.Sprintf(": fixes c%04d", broken)
	}
	path := filepath.Join(repo, "subject", "changes", id+".txt")
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return "", "", err
	}
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		return "", "", err
	}
	if err := git(ctx, repo, "add", path); err != nil {
		return "", "", err
	}
	if err := git(ctx, repo, "commit", "--quiet", "-m", msg); err != nil {
		return "", "", err
	}
	sha, err = gitOut(ctx, repo, "rev-parse", "HEAD")
	return sha, msg, err
}

// deliverPush sends the receiver the push webhook GitHub would send.
func deliverPush(ctx context.Context, addr, secret, branch, before, after, msg string) error {
	p := webhook.Push{
		Ref:        "refs/heads/" + branch,
		Before:     before,
		After:      after,
		Commits:    []webhook.Commit{{ID: after, Message: msg, Timestamp: time.Now().UTC().Format(time.RFC3339)}},
		Repository: webhook.Repository{FullName: "local/ci-orchestration-lab"},
	}
	body, _ := json.Marshal(p)
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+addr+"/webhook", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(webhook.EventHeader, "push")
	req.Header.Set(webhook.DeliveryHeader, after)
	req.Header.Set(webhook.SignatureHeader, webhook.Sign([]byte(secret), body))
	resp, err := httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		b, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("webhook: %s: %s", resp.Status, b)
	}
	return nil
}

var gitIdentity = []string{"-c", "user.name=ci-orchestration-lab experiment", "-c", "user.email=lab@example.invalid", "-c", "commit.gpgsign=false"}

func git(ctx context.Context, dir string, args ...string) error {
	return sh(ctx, "", "git", append(append([]string{"-C", dir}, gitIdentity...), args...)...)
}

func gitOut(ctx context.Context, dir string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "git", append(append([]string{"-C", dir}, gitIdentity...), args...)...)
	out, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("git %s: %w", strings.Join(args, " "), err)
	}
	return strings.TrimSpace(string(out)), nil
}

func sh(ctx context.Context, dir, name string, args ...string) error {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("%s %s: %w\n%s", name, strings.Join(args, " "), err, out)
	}
	return nil
}
