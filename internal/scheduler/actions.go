package scheduler

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/url"
	"strings"
	"time"

	"github.com/walkerrandolphsmith/ci-orchestration-lab/internal/github"
	"github.com/walkerrandolphsmith/ci-orchestration-lab/internal/protocol"
)

// Actions runs the pipeline as a GitHub Actions workflow. It dispatches the
// workflow with workflow_dispatch, finds the run, polls it until it is
// complete, and reads the subject's report from the run's artifact.
//
// The workflow must accept the inputs sha, base_sha and run_id (plus the
// names in Inputs), use run_id at the start of its run-name, and upload
// the report as an artifact named report-<run_id>.
type Actions struct {
	Client *github.Client
	// Repo is owner/name.
	Repo string
	// Workflow is the workflow file name, for example orchestrated.yml.
	Workflow string
	// Ref is the branch the workflow is dispatched on.
	Ref string
	// Inputs are extra workflow inputs sent with every run.
	Inputs map[string]string
	// Poll is how often a run is polled.
	Poll time.Duration
	// FindTimeout bounds the search for a dispatched run.
	FindTimeout time.Duration
	Logger      *log.Logger
}

// Name implements Executor.
func (a *Actions) Name() string { return "github" }

// Run implements Executor.
func (a *Actions) Run(ctx context.Context, req protocol.RunRequest) protocol.RunResult {
	res := protocol.RunResult{}
	dispatched := time.Now()
	id, err := a.dispatch(ctx, req)
	if err != nil {
		return errResult(res, err)
	}
	if id == 0 {
		id, err = a.find(ctx, req.RunID, dispatched)
		if err != nil {
			return errResult(res, err)
		}
	}
	run, err := a.wait(ctx, id)
	if err != nil {
		return errResult(res, err)
	}
	res.URL = run.HTMLURL
	res.StartedAt = run.RunStartedAt
	res.CompletedAt = run.UpdatedAt
	res.RealSeconds = run.UpdatedAt.Sub(run.RunStartedAt).Seconds()
	switch run.Conclusion {
	case "success":
		res.Status = protocol.StatusPassed
	case "failure":
		res.Status = protocol.StatusFailed
	default:
		res.Status = protocol.StatusError
		res.Error = "run concluded " + run.Conclusion
	}
	rep, err := a.report(ctx, id, req.RunID)
	if err != nil {
		a.logf("run %s: no report: %v", req.RunID, err)
		if res.Status == protocol.StatusPassed {
			// A pass without a report can't be trusted.
			res.Status = protocol.StatusError
			res.Error = "no report: " + err.Error()
		}
		return res
	}
	res.ModeledSeconds = rep.ModeledSeconds
	res.Changes = rep.Changes
	res.FailedTests = rep.FailedTests
	return res
}

func (a *Actions) logf(format string, args ...any) {
	if a.Logger != nil {
		a.Logger.Printf(format, args...)
	}
}

func (a *Actions) dispatch(ctx context.Context, req protocol.RunRequest) (int64, error) {
	inputs := map[string]string{"sha": req.SHA, "base_sha": req.BaseSHA, "run_id": req.RunID}
	for k, v := range a.Inputs {
		inputs[k] = v
	}
	body := map[string]any{"ref": a.Ref, "inputs": inputs, "return_run_details": true}
	var out struct {
		WorkflowRunID int64 `json:"workflow_run_id"`
	}
	path := fmt.Sprintf("/repos/%s/actions/workflows/%s/dispatches", a.Repo, url.PathEscape(a.Workflow))
	var err error
	for attempt := 1; attempt <= 5; attempt++ {
		_, err = a.Client.Do(ctx, "POST", path, body, &out)
		if err == nil {
			return out.WorkflowRunID, nil
		}
		var ge *github.Error
		if errors.As(err, &ge) && ge.Status >= 400 && ge.Status < 500 && ge.Status != 429 {
			return 0, fmt.Errorf("dispatch %s: %w", a.Workflow, err)
		}
		a.logf("dispatch %s: %v (attempt %d)", req.RunID, err, attempt)
		if !sleep(ctx, time.Duration(attempt)*2*time.Second) {
			return 0, ctx.Err()
		}
	}
	return 0, fmt.Errorf("dispatch %s: %w", a.Workflow, err)
}

// find looks for the run whose title starts with the run id. It is the
// fallback when the dispatch answer has no run id.
func (a *Actions) find(ctx context.Context, runID string, since time.Time) (int64, error) {
	timeout := a.FindTimeout
	if timeout == 0 {
		timeout = 2 * time.Minute
	}
	deadline := time.Now().Add(timeout)
	q := url.Values{}
	q.Set("event", "workflow_dispatch")
	q.Set("branch", a.Ref)
	q.Set("per_page", "100")
	q.Set("created", ">="+since.Add(-2*time.Minute).UTC().Format(time.RFC3339))
	path := fmt.Sprintf("/repos/%s/actions/workflows/%s/runs?%s", a.Repo, url.PathEscape(a.Workflow), q.Encode())
	for time.Now().Before(deadline) {
		var out struct {
			Runs []github.WorkflowRun `json:"workflow_runs"`
		}
		if _, err := a.Client.Do(ctx, "GET", path, nil, &out); err != nil {
			a.logf("find %s: %v", runID, err)
		}
		for _, r := range out.Runs {
			if r.DisplayTitle == runID || strings.HasPrefix(r.DisplayTitle, runID+" ") {
				return r.ID, nil
			}
		}
		if !sleep(ctx, 3*time.Second) {
			return 0, ctx.Err()
		}
	}
	return 0, fmt.Errorf("no workflow run titled %s within %s", runID, timeout)
}

func (a *Actions) wait(ctx context.Context, id int64) (github.WorkflowRun, error) {
	poll := a.Poll
	if poll == 0 {
		poll = 5 * time.Second
	}
	path := fmt.Sprintf("/repos/%s/actions/runs/%d", a.Repo, id)
	failures := 0
	for {
		var run github.WorkflowRun
		_, err := a.Client.Do(ctx, "GET", path, nil, &run)
		switch {
		case err != nil:
			failures++
			if failures > 20 {
				return run, fmt.Errorf("poll run %d: %w", id, err)
			}
		case run.Status == "completed":
			return run, nil
		default:
			failures = 0
		}
		if !sleep(ctx, poll) {
			return run, ctx.Err()
		}
	}
}

func (a *Actions) report(ctx context.Context, id int64, runID string) (report, error) {
	var out struct {
		Artifacts []github.Artifact `json:"artifacts"`
	}
	path := fmt.Sprintf("/repos/%s/actions/runs/%d/artifacts", a.Repo, id)
	if _, err := a.Client.Do(ctx, "GET", path, nil, &out); err != nil {
		return report{}, err
	}
	for _, art := range out.Artifacts {
		if art.Name != "report-"+runID || art.Expired {
			continue
		}
		b, err := a.Client.Download(ctx, art.ArchiveDownloadURL)
		if err != nil {
			return report{}, err
		}
		return readReportZip(b)
	}
	return report{}, fmt.Errorf("artifact report-%s not found", runID)
}

func readReportZip(b []byte) (report, error) {
	zr, err := zip.NewReader(bytes.NewReader(b), int64(len(b)))
	if err != nil {
		return report{}, err
	}
	for _, f := range zr.File {
		if !strings.HasSuffix(f.Name, ".json") {
			continue
		}
		rc, err := f.Open()
		if err != nil {
			return report{}, err
		}
		data, err := io.ReadAll(io.LimitReader(rc, 1<<20))
		rc.Close()
		if err != nil {
			return report{}, err
		}
		var rep report
		if err := json.Unmarshal(data, &rep); err != nil {
			return report{}, err
		}
		return rep, nil
	}
	return report{}, errors.New("no JSON file in the artifact")
}

func sleep(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}
