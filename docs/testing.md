# Testing strategy

`filecluster` moves and classifies irreplaceable personal media. Tests therefore
prove business rules and safety invariants first; code coverage is a regression
signal, not evidence of correctness by itself.

## Test layers

| Layer | Purpose | Runs in pull requests |
| --- | --- | --- |
| Unit | Isolate a rule, data transformation, parser, or operation helper. | Yes |
| Integration | Exercise collaborating modules against a temporary filesystem. | Yes |
| Acceptance | Invoke an installed command against a small fixture tree. | Yes |
| Property | Generate bounded input variations to prove general invariants. | Yes |
| Provider | Exercise real optional OCR/semantic adapters. | Scheduled/manual |
| Platform | Exercise real media and filesystem behavior on each supported OS. | Scheduled/manual |
| Performance | Detect large-library time and memory regressions. | Scheduled/manual |
| Mutation | Check that important assertions kill plausible logic mistakes. | Scheduled/manual |

Tests must be deterministic. Use `tmp_path` for filesystem work, generated or
redistribution-safe media only, and fake providers for the ordinary test suite.
Do not make a test rely on a network service, a locally installed model, a
personal photo, the host timezone, or an undeclared executable.

## Requirement and invariant traceability

The test suite owns the supported CLI workflows: `run`, `reconcile`, `dedup`,
`catalog`, and curation. Experimental GUI launchers are outside this acceptance
scope until they become supported interfaces.

| Requirement or invariant | Primary tests | Coverage focus |
| --- | --- | --- |
| Timestamp precedence and normalization | `test_image_reader.py`, `test_utlis.py` | EXIF, MOV, and filesystem fallback |
| Time-gap event clustering | `test_image_grouper.py`, `test_file_cluster.py` | Cluster boundaries, target names, existing-cluster assignment |
| Duplicate matching | `test_dedup.py`, `test_reconcile.py` | Size -> partial hash -> full hash cascade |
| MOVE, COPY, and NOP behavior | `test_file_operations.py`, `test_cli.py` | Source preservation and planned destinations |
| Dry run performs no writes | `test_cli.py`, `test_reconcile.py`, `test_dedup.py`, `curation/test_cli.py` | Media and catalog remain unchanged |
| A destination is never overwritten | `test_file_operations.py`, `test_reconcile.py`, `curation/test_operations.py` | Existing files, symlinks, and write-time races |
| Cache validity | `test_catalog.py`, `test_reconcile.py`, `test_dedup.py`, `curation/test_pipeline.py` | Content, mtime, configuration, and model invalidation |
| Curation remains safe when uncertain | `curation/test_scoring.py`, `curation/test_pipeline.py` | Failure and ambiguity resolve to `review` |
| CLI contract and automation | `test_cli.py`, `curation/test_cli.py` | Exit codes, JSON, reports, stdout/stderr |
| Bounded user-facing output | `test_ui.py`, `test_cli.py`, `curation/test_reporting.py` | Large plans do not create unbounded terminal output |

When adding behavior, update this table and put the primary regression test in
the workflow test module. Add a test name or a short comment that identifies
the rule being protected.

## Test selection

The full deterministic suite is the default:

```bash
make test
```

As specialized suites are introduced, use these markers:

| Marker | Meaning |
| --- | --- |
| `integration` | Multiple components, CLI invocation, or real temporary filesystem behavior |
| `provider` | Requires an optional real OCR or semantic provider |
| `platform` | Depends on OS-specific media or filesystem behavior |
| `performance` | Measures resource use at scale |
| `mutation` | Assertion-strength target for mutation testing |

Markers are registered strictly, so a misspelled marker fails rather than
quietly skipping its intended CI tier. The fast PR suite remains complete until
a test is explicitly assigned to a specialized tier.

## CI policy

Pull requests run formatting, linting, type checks, deterministic unit and
integration tests, acceptance tests, property tests, and branch coverage.
Scheduled or manually dispatched jobs run optional providers, an OS/media
matrix, performance checks, and mutation testing.

New specialized jobs must publish their reports as artifacts and distinguish an
environment failure (for example, a missing OS capability) from a product
failure. A skip must state the missing capability explicitly.

## Coverage policy

Coverage measures branches and excludes experimental GUI launchers and trivial
module entry points. The initial project floor is 85%, intentionally below the
88% planning baseline. Raise it only after closing a named business-risk gap;
never add shallow assertions merely to increase a percentage.

## Mutation testing

Coverage says a line ran. Mutation testing says that if the line were wrong, a
test would fail. It injects one small fault at a time — flipping a comparison,
replacing an argument with `None`, deleting a statement — and reruns the
selected tests against each mutant.

The target is `file_operations.py` and its direct tests, because that module
protects every destructive workflow. Expand the target only after the current
one is fully justified.

```bash
make mutation         # run the mutants
make mutation-score   # summarize and enforce the floor
```

### Reading the results

`mutmut results` **lists only the mutants that were not killed.** A healthy run
therefore looks alarming: a page of `survived` lines with no mention of the
hundreds that died. It is not a score.

The score comes from the stats file:

```bash
uv run mutmut export-cicd-stats   # writes mutants/mutmut-cicd-stats.json
```

| Status | Meaning |
| --- | --- |
| `killed` | A test failed when the fault was injected. The assertion works. |
| `survived` | Every test still passed **with a bug in the code**. A gap. |
| `timeout` | The mutant did not terminate. Counted as killed. |
| `suspicious`, `skipped`, `no_tests` | Infrastructure noise, not a verdict on the tests. |

Mutation score is `killed / (killed + survived)`. Use `mutmut show <mutant>` to
print the surviving diff and `mutmut browse` to review interactively.

The current baseline is **100% of 267 mutants**, and the scheduled job fails
below that floor (`MUTATION_SCORE_FLOOR` in the `Makefile`). Three mutants are
recorded as timeouts: they corrupt a loop counter in `unique_name` and
`reserve_exclusive` so it never advances, and the resulting hang is a kill.

Delete the `mutants/` directory before rerunning after a test change; mutmut
caches per-function results and will otherwise reuse stale verdicts.

### Policy

- **Every surviving mutant must be either killed or justified in writing.** The
  goal is not 100%: some mutants are semantically equivalent to the original and
  cannot be killed by any test.
- **Assert contents, not counts.** Most survivors here came from tests that
  checked `plan.n_skips == 2` without ever inspecting what was inside those
  operations, which let an argument be replaced by `None` unnoticed.
- **Cosmetic mutants are suppressed, not tested.** Log messages and progress
  labels are mutated for casing and content; asserting them couples tests to
  phrasing rather than behavior. They are excluded with `# pragma: no mutate`
  on the literal, or through `do_not_mutate_patterns` in `[tool.mutmut]`.
  Suppression must be narrow: a progress *label* is cosmetic, but the *total*
  it reports is behavior and stays mutable.
- **Name tests for the guarantee they protect**, never for the mutant that
  prompted them. The mutant identifier belongs in the commit message.
- Keep new tests fast. Mutation reruns the selected tests once per mutant, so a
  slow test is multiplied by the mutant count.

## Fixture policy

- Keep smoke fixtures small and descriptive under `tests/assets/`.
- Add generated fixtures in the test that uses them when they do not need to be
  shared.
- Maintain a separate, privacy-safe representative-media corpus for platform
  jobs: JPEG with and without EXIF, HEIC, MOV, MP4, sidecars, corrupt media,
  Unicode names, and case collisions.
- Pin optional provider revisions and cache their assets only in provider jobs.

## Local commands

```bash
make test
make coverage
make test-fast
make test-integration
make test-provider
make test-platform
make test-performance
make mutation
make mutation-score
```

Provider, platform, and performance commands may require extras or host tools
described by their job documentation.
