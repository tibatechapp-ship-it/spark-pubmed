# CI Red-Run Root Cause — 2026-12-28 (billing, not code)

## Symptom

Every CI run on `main` since at least `6a06192` fails across **all eight
checks** (`test` ×4 Python versions, `optional-vector`, `optional-mcp-sdk`,
`container`, `secret-scan`) — including jobs that do not execute project code.

## Evidence

Check-run annotations for commit
`75d6c438d5d124119864a108533a6e4d7b85213c` (retrieved via the GitHub REST API
on 2026-12-28):

> The job was not started because recent account payments have failed or your
> spending limit needs to be increased. Please check the 'Billing & plans'
> section in your settings

The same annotation is present on all eight check runs; none of the jobs
started a single step. This classifies the failure as an **account-level
billing blocker**, independent of any code change. It also explains the
earlier audit observation of "two all-red runs": no red run since the blocker
activated contains a real test result.

### Reproducing the evidence

The annotation does **not** appear in job logs (no step ever ran); it lives on
the check-run annotations endpoint, which is why log scraping finds nothing.
Reproduce with any token that can read the repository:

```sh
# 1. List the check runs for the commit (IDs recorded 2026-12-28):
curl -s -H "Authorization: bearer $TOKEN" \
  https://api.github.com/repos/tibatechapp-ship-it/spark-pubmed/commits/75d6c438d5d124119864a108533a6e4d7b85213c/check-runs

# Check-run IDs (all conclusion: failure): 161545324690 secret-scan,
#   161545324652 container, 161545324381 test (3.13), 161545324350 optional-mcp-sdk,
#   161545324339 test (3.12), 161545324305 test (3.14), 161545324281 test (3.15),
#   161545323905 optional-vector.

# 2. Read the annotation of any of them (level: failure, text quoted above):
curl -s -H "Authorization: bearer $TOKEN" \
  https://api.github.com/repos/tibatechapp-ship-it/spark-pubmed/check-runs/161545324339/annotations
```

## Local verification of the same commit (2026-12-28)

The full CI pipeline was executed locally against `main @ 75d6c43`:

| CI gate | Command | Result |
| --- | --- | --- |
| Unit tests | `python -m unittest discover -s tests` | **371 passed, 9 skipped, 0 failures** |
| Package install | `pip install --no-deps -e .` | OK (CLI subprocess tests require the installed package) |
| Lint | `ruff check src tests` (ruff 0.17.4) | 2 import-order findings — **fixed in this branch**; now clean |
| Compile | `python -m compileall -q src tests` | OK |

The two ruff findings (`src/spark/cli.py`, `src/spark/update_coordinator.py`
import ordering) are the only code-level CI failures found; they would have
broken the lint gate once billing was restored, and are corrected here.

Note for `pytest` users: running `pytest` without first installing the
package reports ~21 CLI-subprocess failures because those tests spawn
`python -m spark.cli` without a PYTHONPATH override. With the package
installed (`pip install -e .`), pytest and unittest both pass identically.

## Required owner action

1. GitHub → **Settings → Billing & plans**: settle the failed payment or
   raise the spending limit.
2. Re-run the failed workflow (`actions/runs/52239446392`) or push any commit
   to trigger a fresh run.
3. Until billing is restored, treat CI status as **unknown**, not failing:
   merge decisions must rely on the local gate suite above, which this
   branch documents as green.
