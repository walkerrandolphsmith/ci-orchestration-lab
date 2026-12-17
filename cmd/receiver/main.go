// Command receiver takes GitHub push webhooks for the orchestrated branch
// and decides what to test. It sends run requests to the scheduler and
// takes the results back on /results.
//
// The webhook secret comes from LAB_WEBHOOK_SECRET.
package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/walkerrandolphsmith/ci-orchestration-lab/internal/receiver"
	"github.com/walkerrandolphsmith/ci-orchestration-lab/internal/strategy"
)

func main() {
	addr := flag.String("addr", envOr("LAB_RECEIVER_ADDR", "127.0.0.1:8080"), "listen address")
	branch := flag.String("branch", envOr("LAB_BRANCH", "lab/trunk"), "orchestrated branch (never main)")
	strat := flag.String("strategy", envOr("LAB_STRATEGY", strategy.Nested), "nested, batch or serial")
	maxBatch := flag.Int("max-batch", 16, "largest shard, in commits")
	storePath := flag.String("store", envOr("LAB_RECEIVER_STORE", "var/receiver-state.json"), "state file")
	schedURL := flag.String("scheduler", envOr("LAB_SCHEDULER_URL", "http://127.0.0.1:8081"), "scheduler base URL")
	callback := flag.String("callback", "", "URL the scheduler posts results to (default http://<addr>/results)")
	prefix := flag.String("run-prefix", "lab", "prefix of every run id")
	debounce := flag.Duration("debounce", 500*time.Millisecond, "wait this long after a push before planning a round")
	maxAttempts := flag.Int("max-attempts", 3, "rounds in a row with no pass before stalling")
	flag.Parse()

	secret := os.Getenv("LAB_WEBHOOK_SECRET")
	if secret == "" {
		log.Fatal("LAB_WEBHOOK_SECRET is not set")
	}
	if *branch == "main" || *branch == "master" {
		log.Fatalf("refusing to orchestrate %s: use a separate branch such as lab/trunk", *branch)
	}
	if *callback == "" {
		*callback = "http://" + *addr + "/results"
	}
	logger := log.New(os.Stderr, "receiver: ", log.LstdFlags|log.Lmicroseconds)
	srv, err := receiver.New(receiver.Config{
		Branch:       *branch,
		Strategy:     *strat,
		MaxBatch:     *maxBatch,
		Secret:       []byte(secret),
		StorePath:    *storePath,
		SchedulerURL: *schedURL,
		CallbackURL:  *callback,
		RunPrefix:    *prefix,
		Debounce:     *debounce,
		MaxAttempts:  *maxAttempts,
		Logger:       logger,
	})
	if err != nil {
		logger.Fatal(err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go srv.Run(ctx)
	hs := &http.Server{Addr: *addr, Handler: srv.Handler(), ReadHeaderTimeout: 10 * time.Second}
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		hs.Shutdown(shutdown)
	}()
	logger.Printf("listening on %s for pushes to %s, strategy %s, scheduler %s", *addr, *branch, *strat, *schedURL)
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
