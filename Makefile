# Local commands of the lab. `make help` lists the targets.
SHELL := bash
.SHELLFLAGS := -eu -o pipefail -c
.DEFAULT_GOAL := help

.PHONY: help build test lint subject evidence-local evidence-sweep evidence-github

help: ## List the targets
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-16s %s\n", $$1, $$2}'

build: ## Build the receiver, the scheduler and the experiment driver into bin/
	go build -o bin/ ./cmd/...

test: ## Run the lab's tests with the race detector
	go test -race -count=1 ./...

subject: ## Run the subject's pipeline once at HEAD, with flakes at LAB_FLAKE_RATE
	subject/ci/pipeline.sh

lint: ## gofmt, go vet and shellcheck
	@test -z "$$(gofmt -l .)" || { gofmt -l .; exit 1; }
	go vet ./...
	cd subject && go vet ./...
	shellcheck subject/ci/*.sh scripts/*.sh

evidence-local: ## Run the local experiments and rewrite docs/evidence/local-*
	scripts/evidence-local.sh

evidence-sweep: ## Run the seed sweep and rewrite docs/evidence/sweep.*
	scripts/evidence-sweep.sh

evidence-github: ## Run the GitHub experiments and rewrite docs/evidence/gh-*
	scripts/evidence-github.sh
