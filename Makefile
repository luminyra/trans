# Development tasks. Run `make` or `make help` to list them.
#
# Targets run against the selected workspace, or use temporary module files
# to resolve sibling modules from this checkout in standalone mode.

GO    ?= go
BUF   ?= buf
BENCH ?= .
COUNT ?= 6
COVER_MIN ?= 95

MODULES := . rpc rest sse ws proto
EXAMPLE_MODULES := examples/health examples/observability
GOWORK ?= off
export GOWORK
comma := ,
COVER_TARGETS := $(addprefix cover-,$(MODULES))

# in_modules runs $(1) in every module, or in the modules listed in $(2),
# with that module's package pattern in $$pkgs. $$local lists the
# repository's modules that a module uses; they are replaced with this
# checkout in a temporary go.mod.
define in_modules
	@set -eu; root=$$(pwd); tmp=$$(mktemp -d); trap 'rm -r "$$tmp"' EXIT; \
	for module in $(or $(2),$(MODULES)); do ( \
		cd "$$module"; pkgs=./...; local=; \
		case "$$module" in \
			rpc) local="." ;; \
			rest) local=". rpc sse" ;; \
			proto) pkgs="./cmd/... ./internal/..."; local=". rpc rest sse" ;; \
		esac; \
		if [ "$$GOWORK" = off ] && [ -n "$$local" ]; then \
			modfile="$$tmp/$$(basename "$$(pwd)").mod"; \
			cp go.mod "$$modfile"; if [ -f go.sum ]; then cp go.sum "$${modfile%.mod}.sum"; fi; \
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
.PHONY: $(COVER_TARGETS)
.PHONY: help fmt fmt-check tidy vet fix test race cover bench programs example-check observability proto autobahn check clean

help: ## List the available targets
	@awk 'BEGIN { FS = ":.*## " } /^[a-z-]+:.*## / { printf "  %-10s %s\n", $$1, $$2 }' $(MAKEFILE_LIST)

fmt: ## Format all Go files
	gofmt -w .

fmt-check: ## Fail if a Go file is not formatted
	@files="$$(gofmt -l .)" || exit 1; \
	test -z "$$files" || { echo "Run gofmt on:"; echo "$$files"; exit 1; }

tidy: ## Check each module against published versions
	@set -eu; for module in $(MODULES) $(EXAMPLE_MODULES); do (cd "$$module" && GOWORK=off $(GO) mod tidy -diff); done

vet: ## Run go vet
	$(call in_modules,$(GO) vet $$pkgs;)

fix: ## Fail if go fix would change a file in any module (the CI gate)
	@test -f go.mod && find . -name go.mod -not -path './.git/*' -exec sh -c ' \
		status=0; for mod do \
			dir=$${mod%/*}; out=$$(cd "$$dir" && $(GO) fix -diff ./...) || status=1; \
			if [ -n "$$out" ]; then printf "%s\n" "$$out"; status=1; fi; \
		done; exit $$status' sh {} +

test: ## Run the tests
	$(call in_modules,$(GO) test -count=1 $$pkgs;)

race: ## Run the tests with the race detector, in random order
	$(call in_modules,$(GO) test -race -count=1 -shuffle=on $$pkgs;)

# Example programs are excluded from the library coverage threshold.
cover: $(COVER_TARGETS) ## Fail if a module's statement coverage is below COVER_MIN

$(COVER_TARGETS): cover-%:
	$(call in_modules, \
		$(GO) list $$pkgs > "$$tmp/packages"; \
		cover=$$(grep -v /examples/ "$$tmp/packages" | paste -sd$(comma) -); \
		test -n "$$cover"; \
		$(GO) test -race -count=1 -shuffle=on -coverpkg="$$cover" -coverprofile="$$tmp/coverage.out" $$pkgs > "$$tmp/coverage.log" || { cat "$$tmp/coverage.log"; exit 1; }; \
		$(GO) tool cover -func="$$tmp/coverage.out" > "$$tmp/report"; \
		awk -v min="$(COVER_MIN)" '/^total:/ { print "coverage: " $$NF " (minimum " min "%)"; ok = ($$NF+0 >= min) } END { exit !ok }' "$$tmp/report";,$*)

bench: ## Run benchmarks (BENCH=regexp, COUNT=runs) and save them to bench.txt
	@: > bench.txt
	$(call in_modules,$(GO) test -run='^$$' -bench='$(BENCH)' -benchmem -count=$(COUNT) ./... >> "$$root/bench.txt";,. rpc rest)
	@cat bench.txt

programs: ## Run the standalone example programs
	$(call in_modules,$(GO) run .;,examples/health)

proto: ## Lint the annotations and check the committed descriptors
	cd proto && $(BUF) lint && $(BUF) format --diff --exit-code
	cd proto && $(GO) test -count=1 -run='^Example' ./trans/v1
	@set -eu; out=$$(mktemp -d); trap 'rm -r "$$out"' EXIT; \
	(cd proto && $(BUF) generate -o "$$out"); \
	cmp proto/trans/v1/binding.pb.go "$$out/trans/v1/binding.pb.go"; \
	cmp proto/trans/v1/access.pb.go "$$out/trans/v1/access.pb.go"; \
	cmp proto/testdata/v1/access_fixture.pb.go "$$out/testdata/v1/access_fixture.pb.go"

example-check: ## Verify the runnable examples and enforce coverage
	$(call in_modules,$(GO) vet $$pkgs && \
		$(GO) test -race -count=1 -shuffle=on -coverpkg=./... -coverprofile="$$tmp/example.out" $$pkgs && \
		$(GO) tool cover -func="$$tmp/example.out" > "$$tmp/report" && \
		awk -v min="$(COVER_MIN)" '/^total:/ { print "coverage: " $$NF " (minimum " min "%)"; ok = ($$NF+0 >= min) } END { exit !ok }' "$$tmp/report";,$(EXAMPLE_MODULES))

observability: ## Verify the HTTP-to-gRPC trace and log example
	$(MAKE) example-check EXAMPLE_MODULES=examples/observability

autobahn: ## Run the Autobahn WebSocket conformance suite against ws in Docker
	cd ws && $(GO) vet -tags autobahn . && $(GO) test -tags autobahn -run '^TestAutobahn' -count=1 -timeout 40m -v .

check: fmt-check tidy vet fix cover proto example-check programs ## Run the same checks as CI

clean: ## Remove files created by bench
	rm -f coverage.out bench.txt
