.DEFAULT_GOAL := help

COVER_FILE ?= coverage.out

MODULES := . modules/medrecover modules/medslog modules/medprometheus modules/medotel
.PHONY: build
build: ## Build a command to quickly check compiles.
	@for dir in $(MODULES); do (cd $$dir && go build ./...) || exit 1; done

.PHONY: tidy
tidy: ## Run go mod tidy for every module.
	@for dir in $(MODULES); do (cd $$dir && go mod tidy) || exit 1; done

.PHONY: check
check: build tidy lint test ## Runs all necessary code checks.

.PHONY: test
test: ## Run all tests.
	@for dir in $(MODULES); do \
		(cd $$dir && go test -race -coverprofile=$(COVER_FILE) ./...) || exit 1; \
	done

.PHONY: bench
bench: ## Run the benchmarks of the root module.
	@go test -run '^$$' -bench . -benchmem . || exit 1

.PHONY: coverage
coverage: ## Print the total test coverage of every module.
	@for dir in $(MODULES); do \
		(cd $$dir \
			&& name=$$(go list -m) \
			&& go tool cover -func=$(COVER_FILE) \
			| grep ^total | tr -s '\t' | sed "s|^|$${name##*/} |") || exit 1; \
	done

.PHONY: lint
lint: lint-go lint-yaml lint-md ## Run all project linters.

.PHONY: lint-md
lint-md: ## Lint Markdown files with markdownlint-cli2.
	@npx -y -p markdownlint-cli2@0.24.2 markdownlint-cli2 '*.md'

.PHONY: lint-go
lint-go: tools ## Lint Go files with golangci-lint and apply fixes.
	@for dir in $(MODULES); do (cd $$dir && golangci-lint run --fix ./...) || exit 1; done

.PHONY: lint-yaml
lint-yaml: ## Lint YAML files with ansible-lint and apply fixes.
	@ansible-lint --fix $$(find . -maxdepth 1 \( -name '*.yml' -o -name '*.yaml' \)) $$(find .github -name '*.yml' -o -name '*.yaml')
	@yamllint -s .
	@if find . -name '*.yaml' -not -path './.git/*' | grep .; then \
		echo "ERROR: files with the .yaml extension are found"; \
		echo "Try renaming them to .yml, e.g. 'git mv example.yaml example.yml'"; \
		exit 1; \
	fi

.PHONY: tools
tools: ## Install all needed tools, e.g.
	@go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.15.0

.PHONY: help
help: ## Show help for each of the Makefile targets.
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-30s\033[0m %s\n", $$1, $$2}'
