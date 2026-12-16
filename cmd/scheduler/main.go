// Command scheduler runs pipeline runs that the receiver asks for, with a
// concurrency limit, and posts each result back. The executor is either
// local (the subject's pipeline in a scratch worktree) or github (a GitHub
// Actions workflow_dispatch run).
package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/walkerrandolphsmith/ci-orchestration-lab/internal/github"
	"github.com/walkerrandolphsmith/ci-orchestration-lab/internal/scheduler"
)

func main() {
	addr := flag.String("addr", envOr("LAB_SCHEDULER_ADDR", "127.0.0.1:8081"), "listen address")
	executor := flag.String("executor", "local", "local or github")
	concurrency := flag.Int("concurrency", 4, "most runs at once")
	// local
	repo := flag.String("repo", ".", "local: git repository with the orchestrated branch")
	scratch := flag.String("scratch", "", "local: directory for scratch worktrees (default a temporary directory)")
	logDir := flag.String("log-dir", "var/runs", "local: directory for run logs and reports")
	// github
	ghRepo := flag.String("github-repo", "walkerrandolphsmith/ci-orchestration-lab", "github: owner/name")
	workflow := flag.String("workflow", "orchestrated.yml", "github: workflow file")
	ref := flag.String("ref", envOr("LAB_BRANCH", "lab/trunk"), "github: branch to dispatch the workflow on")
	poll := flag.Duration("poll", 5*time.Second, "github: how often to poll a run")
	flag.Parse()

	logger := log.New(os.Stderr, "scheduler: ", log.LstdFlags|log.Lmicroseconds)
	// The subject's knobs go to every run, locally as environment
	// variables and on GitHub as workflow inputs.
	knobs := map[string]string{}
	for env, input := range map[string]string{"LAB_TIME_SCALE": "time_scale", "LAB_FLAKE_RATE": "flake_rate", "LAB_FLAKE_SEED": "flake_seed"} {
		if v := os.Getenv(env); v != "" {
			knobs[input] = v
		}
	}

	var ex scheduler.Executor
	switch *executor {
	case "local":
		dir := *scratch
		if dir == "" {
			d, err := os.MkdirTemp("", "lab-worktrees-")
			if err != nil {
				logger.Fatal(err)
			}
			dir = d
		}
		absRepo, err := filepath.Abs(*repo)
		if err != nil {
			logger.Fatal(err)
		}
		absLogs, err := filepath.Abs(*logDir)
		if err != nil {
			logger.Fatal(err)
		}
		var env []string
		for _, name := range []string{"LAB_TIME_SCALE", "LAB_FLAKE_RATE", "LAB_FLAKE_SEED"} {
			if v := os.Getenv(name); v != "" {
				env = append(env, name+"="+v)
			}
		}
		ex = &scheduler.Local{Repo: absRepo, Scratch: dir, LogDir: absLogs, Env: env}
	case "github":
		tok, err := github.TokenFromEnv()
		if err != nil {
			logger.Fatal(err)
		}
		if *ref == "main" || *ref == "master" {
			logger.Fatalf("refusing to dispatch on %s: use the orchestrated branch", *ref)
		}
		ex = &scheduler.Actions{Client: github.NewClient(tok), Repo: *ghRepo, Workflow: *workflow, Ref: *ref, Inputs: knobs, Poll: *poll, Logger: logger}
	default:
		logger.Fatalf("unknown executor %q", *executor)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	s := scheduler.New(ex, *concurrency, logger)
	s.Start(ctx)
	hs := &http.Server{Addr: *addr, Handler: s.Handler(), ReadHeaderTimeout: 10 * time.Second}
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		hs.Shutdown(shutdown)
	}()
	logger.Printf("listening on %s, executor %s, concurrency %d", *addr, ex.Name(), *concurrency)
	if err := hs.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		logger.Fatal(err)
	}
}

func envOr(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}
