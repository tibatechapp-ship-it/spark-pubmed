# Contributing to SPARK

## Working agreement

- Keep changes focused and reviewable; one concern per pull request where practical.
- Do not merge pull requests or modify `main` without explicit maintainer approval.
- Do not add bulk PubMed/PMC files, downloaded datasets, generated indexes, credentials, or private data to Git.
- Do not claim a benchmark, test, or validation passed unless the command ran and its result is recorded.
- Preserve source identifiers and provenance in retrieval-related changes.
- Distinguish retrieval relevance from scientific support.

## Development setup

SPARK's package scaffold currently targets Python 3.12 or newer and has no runtime dependencies.

```bash
python -m venv .venv
. .venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -e .
python -m unittest discover -s tests -v
spark --version
```

## Pull request checklist

- [ ] Explain the problem and the intended behavior.
- [ ] Add or update tests.
- [ ] Record the exact test commands and outcomes.
- [ ] Document data sources, checksums, and evaluation-set changes where relevant.
- [ ] State limitations and unverified behavior.
- [ ] Confirm no dataset, index, secret, or unrelated artifact is included.
