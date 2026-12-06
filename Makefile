# Development tasks. Run `make` or `make help` to list them.
#
# The library modules are the root module, sse, ws and proto. The
# observability example has its own module for the tracing SDK; its go.mod
# replaces trans with this checkout, so it builds from a clone as is.
# Targets run in each of them with GOWORK=off. The root module's tests use
# sse, and proto depends on the root module, at their released versions, so
# targets in those modules use a temporary go.mod that replaces them with
# this checkout.

GO    ?= go
BUF   ?= buf
BENCH ?= .
COUNT ?= 6
COVER_MIN ?= 95

MODULES := . sse ws proto
export GOWORK := off
comma := ,

# in_modules runs $(1) in every module, or in the modules listed in $(2),
# with that module's package pattern in $$pkgs. $$local lists the
# repository's modules that a module uses; they are replaced with this
# checkout in a temporary go.mod.
define in_modules
	@set -eu; root=$$(pwd); tmp=$$(mktemp -d); trap 'rm -r "$$tmp"' EXIT; \
	for module in $(or $(2),$(MODULES)); do ( \
		cd "$$module"; pkgs=./...; local=; \
		case "$$module" in \
			.) local=sse ;; \
			proto) pkgs="./cmd/... ./internal/..."; local=". sse" ;; \
		esac; \
		if [ -n "$$local" ]; then \
			modfile="$$tmp/$$(basename "$$(pwd)").mod"; \
			cp go.mod "$$modfile"; cp go.sum "$${modfile%.mod}.sum"; \
			for dir in $$local; do \
				path=github.com/luminyra/trans; [ "$$dir" = . ] || path="$$path/$$dir"; \
				$(GO) mod edit -modfile="$$modfile" "-replace=$$path=$$root/$$dir"; \
			done; \
			export GOFLAGS="$${GOFLAGS:-} -modfile=$$modfile"; \
		fi; \
		echo "== $$module"; $(1) \
	); done
endef

.DEFAULT_GOAL := help
.PHONY: help fmt fmt-check tidy vet fix test race cover bench examples observability proto check clean

help: ## List the available targets
	@awk 'BEGIN { FS = ":.*## " } /^[a-z-]+:.*## / { printf "  %-10s %s\n", $$1, $$2 }' $(MAKEFILE_LIST)

fmt: ## Format all Go files
	gofmt -w .

fmt-check: ## Fail if a Go file is not formatted
	@files="$$(gofmt -l .)"; if [ -n "$$files" ]; then echo "not formatted (run make fmt):"; echo "$$files"; exit 1; fi

tidy: ## Check each module's published dependencies without local replacements
	@set -eu; for module in $(MODULES) examples/observability; do (cd "$$module" && $(GO) mod tidy -diff); done

vet: ## Run go vet
	$(call in_modules,$(GO) vet $$pkgs;)

fix: ## Show the modernizations go fix would apply
	$(call in_modules,$(GO) fix -diff $$pkgs;)

test: ## Run the tests
	$(call in_modules,$(GO) test -count=1 $$pkgs;)

race: ## Run the tests with the race detector, in random order
	$(call in_modules,$(GO) test -race -count=1 -shuffle=on $$pkgs;)

# Example programs are excluded from the library coverage threshold.
cover: ## Fail if a module's statement coverage is below COVER_MIN
	$(call in_modules, \
		cover=$$($(GO) list $$pkgs | grep -v /examples/ | paste -sd$(comma) -); \
		$(GO) test -race -count=1 -shuffle=on -coverpkg="$$cover" -coverprofile="$$tmp/coverage.out" $$pkgs >/dev/null; \
		total=$$($(GO) tool cover -func="$$tmp/coverage.out" | awk '/^total:/ { sub(/%/, "", $$NF); print $$NF }'); \
		echo "coverage: $$total% (minimum $(COVER_MIN)%)"; \
		awk -v total="$$total" -v min="$(COVER_MIN)" 'BEGIN { exit !(total >= min) }' || { echo "coverage is below $(COVER_MIN)%"; exit 1; };)

bench: ## Run benchmarks (BENCH=regexp, COUNT=runs) and save them to bench.txt
	$(call in_modules,$(GO) test -run='^$$' -bench='$(BENCH)' -benchmem -count=$(COUNT) ./... > "$$root/bench.txt" && cat "$$root/bench.txt";,.)

examples: ## Run the public examples and the programs under examples/
	$(call in_modules,$(GO) test -v -count=1 -run='^Example' $$pkgs | grep -v '^=== RUN';,$(MODULES) examples/observability)
	$(call in_modules,$(GO) run ./examples/health;,.)

proto: ## Lint the annotations and check the committed descriptor
	cd proto && $(BUF) lint && $(BUF) format --diff --exit-code
	@set -eu; out=$$(mktemp -d); trap 'rm -r "$$out"' EXIT; \
	(cd proto && $(BUF) generate -o "$$out"); \
	cmp proto/trans/v1/binding.pb.go "$$out/trans/v1/binding.pb.go"

observability: ## Verify the HTTP-to-gRPC trace and log example
	$(call in_modules,$(GO) vet $$pkgs && $(GO) test -race -count=1 $$pkgs;,examples/observability)

check: fmt-check tidy vet cover proto observability ## Run the same checks as CI

clean: ## Remove files created by bench
	rm -f coverage.out bench.txt
