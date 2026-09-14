GIT_ROOT ?= $(shell git rev-parse --show-toplevel)

# Minimum acceptable mutation score for `make mutation-score`. See docs/testing.md.
MUTATION_SCORE_FLOOR ?= 100

help: ## Show all Makefile targets
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "\033[33m%-30s\033[0m %s\n", $$1, $$2}'

.PHONY: sync format format-check check lint fix fix-unsafe type clean run-ci test coverage test-fast test-integration test-provider test-platform test-performance mutation mutation-score

sync: ## Install/sync dependencies with uv
	@echo "(uv) Syncing dependencies..."
	@uv sync --group dev

format: ## Format code with ruff formatter
	@echo "(ruff) Formatting codebase..."
	@uv run ruff format src tests

format-check: ## Check formatting without modifying files
	@echo "(ruff) Verifying formatting..."
	@uv run ruff format --check src tests

check: ## Lint with ruff
	@echo "(ruff) Running checks..."
	@uv run ruff check src tests

lint: check ## Alias for check

fix: ## Auto-fix safe issues with ruff
	@echo "(ruff) Fixing issues..."
	@uv run ruff check src tests --fix

fix-unsafe: ## Auto-fix including unsafe fixes
	@echo "(ruff) Applying unsafe fixes..."
	@uv run ruff check src tests --fix --unsafe-fixes

type: ## Running type checker: ty
	@echo "(ty) Typechecking codebase..."
	@uv run ty check src

clean: ## Clean all generated files
	@echo "Cleaning all generated files..."
	@cd $(GIT_ROOT) || exit 1
	@find . -type f -name '*.py[co]' -delete -o -type d -name __pycache__ -delete

run-ci: format-check check type test ## Running all CI checks

test: ## Run tests
	@echo "Running tests..."
	@uv run pytest tests $(shell if [ -n "$(k)" ]; then echo "-k $(k)"; fi)

test-fast: ## Run tests that do not need specialized environments
	@uv run pytest tests -m "not provider and not platform and not performance"

test-integration: ## Run installed-command and multi-component tests
	@uv run pytest tests -m integration

test-provider: ## Run optional real-provider adapter tests
	@uv run pytest tests -m provider

test-platform: ## Run OS/media portability tests
	@uv run pytest tests -m platform

test-performance: ## Run deterministic scale-regression tests
	@uv run pytest tests -m performance

mutation: ## Run focused mutation tests for filesystem operation safety
	@uv run mutmut run --max-children 1

mutation-score: ## Summarize the last mutation run and enforce the score floor
	@uv run mutmut export-cicd-stats >/dev/null
	@uv run python scripts/mutation_score.py --min-score $(MUTATION_SCORE_FLOOR)

coverage: ## Run tests with branch coverage and an 85% floor
	@echo "Running tests with branch coverage..."
	@uv run pytest tests -m "not provider and not platform and not performance" --cov --cov-report=term-missing --cov-report=xml

# ---------------------------------------------------------------------------
# Versioning (bump-my-version)
# ---------------------------------------------------------------------------
bump-patch: ## Bump patch version (0.5.0 → 0.5.1)
	@uv run bump-my-version bump patch

bump-minor: ## Bump minor version (0.5.0 → 0.6.0)
	@uv run bump-my-version bump minor

bump-major: ## Bump major version (0.5.0 → 1.0.0)
	@uv run bump-my-version bump major

bump-show: ## Show current version
	@uv run bump-my-version show current_version

bump-dry: ## Dry-run patch bump (shows what would change)
	@uv run bump-my-version bump patch --dry-run --verbose
