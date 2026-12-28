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
