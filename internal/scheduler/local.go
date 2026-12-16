package scheduler

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"

	"github.com/walkerrandolphsmith/ci-orchestration-lab/internal/protocol"
)

// Local runs the subject's pipeline on this machine. Each run gets a scratch
// git worktree of Repo at the target commit, runs subject/ci/pipeline.sh in
// it, reads the report, and removes the worktree.
type Local struct {
	// Repo is the git repository that holds the orchestrated branch.
	Repo string
	// Scratch is where worktrees are created.
	Scratch string
	// LogDir keeps one log and one report per run.
	LogDir string
	// Env is added to the pipeline's environment (LAB_TIME_SCALE and so on).
	Env []string

	// git serializes worktree add and remove on the shared repository.
	git sync.Mutex
}

// Name implements Executor.
func (l *Local) Name() string { return "local" }

// report is the part of the subject's report the executor reads.
type report struct {
	Passed         bool     `json:"passed"`
	Changes        []string `json:"changes"`
	FailedTests    []string `json:"failed_tests"`
	ModeledSeconds float64  `json:"modeled_seconds"`
}

// Run implements Executor.
func (l *Local) Run(ctx context.Context, req protocol.RunRequest) protocol.RunResult {
	res := protocol.RunResult{}
	if err := os.MkdirAll(l.LogDir, 0o755); err != nil {
		return errResult(res, err)
	}
	logPath := filepath.Join(l.LogDir, req.RunID+".log")
	reportPath := filepath.Join(l.LogDir, req.RunID+".json")
	res.URL = logPath
	if err := os.Remove(reportPath); err != nil && !os.IsNotExist(err) {
		return errResult(res, err)
	}
	logf, err := os.Create(logPath)
	if err != nil {
		return errResult(res, err)
	}
	defer logf.Close()

	dir := filepath.Join(l.Scratch, req.RunID)
	l.git.Lock()
	err = l.runGit(ctx, logf, "worktree", "add", "--detach", dir, req.SHA)
	l.git.Unlock()
	if err != nil {
		return errResult(res, fmt.Errorf("worktree add: %w", err))
	}
	defer func() {
		l.git.Lock()
		defer l.git.Unlock()
		if err := l.runGit(context.Background(), logf, "worktree", "remove", "--force", dir); err != nil {
			fmt.Fprintf(logf, "worktree remove: %v\n", err)
		}
	}()

	cmd := exec.CommandContext(ctx, "bash", "subject/ci/pipeline.sh", req.BaseSHA)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), l.Env...)
	cmd.Env = append(cmd.Env, "LAB_RUN_ID="+req.RunID, "LAB_REPORT="+reportPath)
	cmd.Stdout, cmd.Stderr = logf, logf
	runErr := cmd.Run()

	b, err := os.ReadFile(reportPath)
	if err != nil {
		if runErr != nil {
			return errResult(res, fmt.Errorf("pipeline: %v, and no report", runErr))
		}
		return errResult(res, fmt.Errorf("read report: %w", err))
	}
	var rep report
	if err := json.Unmarshal(b, &rep); err != nil {
		return errResult(res, fmt.Errorf("parse report: %w", err))
	}
	res.ModeledSeconds = rep.ModeledSeconds
	res.Changes = rep.Changes
	res.FailedTests = rep.FailedTests
	if runErr == nil && rep.Passed {
		res.Status = protocol.StatusPassed
	} else {
		res.Status = protocol.StatusFailed
	}
	return res
}

func (l *Local) runGit(ctx context.Context, logf *os.File, args ...string) error {
	cmd := exec.CommandContext(ctx, "git", append([]string{"-C", l.Repo}, args...)...)
	out, err := cmd.CombinedOutput()
	fmt.Fprintf(logf, "$ git %s\n%s", strings.Join(args, " "), out)
	return err
}

func errResult(res protocol.RunResult, err error) protocol.RunResult {
	res.Status = protocol.StatusError
	res.Error = err.Error()
	return res
}
