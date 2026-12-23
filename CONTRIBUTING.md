# Contributing to Sumeh

Thanks for helping improve Sumeh. This guide covers everything needed to get a change merged. By participating you agree to the [Code of Conduct](https://github.com/maltzsama/sumeh/blob/main/CODE_OF_CONDUCT.md).

Everything in the repository is written in **English**: code, comments, documentation, commit messages, issues and pull requests.

## Getting help and reporting problems

- Questions, bugs and feature ideas: [open an issue](https://github.com/maltzsama/sumeh/issues/new/choose) using the matching form.
- Security vulnerabilities: **do not open a public issue.** Follow [SECURITY.md](https://github.com/maltzsama/sumeh/blob/main/SECURITY.md) and use [private vulnerability reporting](https://github.com/maltzsama/sumeh/security/advisories/new).

## Development setup

Supported Python versions are 3.11 to 3.15. The examples use [uv](https://docs.astral.sh/uv/).

```bash
git clone https://github.com/maltzsama/sumeh.git
cd sumeh
uv venv -p 3.12
source .venv/bin/activate
uv pip install -e ".[dev,polars,duckdb,dask]"
```

Install more extras only for the engines you touch: `pyspark`, `ray`, `pyflink`, `athena`, `bigquery`, `snowflake`, `redshift`, `trino`, `doris`. Pandas is a core dependency and needs no extra.

PySpark tests need **Java 17** on the `PATH` (`java -version` should report 17).

## Quality gates

Pull requests must pass the same checks as CI (`.github/workflows/ci.yml`). Run them locally before pushing:

```bash
ruff check .
ruff format --check <the files you touched>
mypy sumeh/ --ignore-missing-imports
pytest tests/
```

Run a single engine or file while iterating:

```bash
pytest tests/engines/test_pandas.py -v
pytest tests/engines/test_pyspark.py -v   # needs the pyspark extra and Java 17
```

CI runs the suite on Python 3.11 to 3.15, runs the PySpark tests on PySpark 3.5 and 4, and runs the suite against the minimum supported dependency versions.

`ruff format` is only enforced on the files you change; do not reformat unrelated files.

Examples in `README.md`, `docs/quickstart.md`, `docs/sumeh/engines/engines.md` and `docs/sumeh/generators.md` are executed as tests by `tests/docs/test_readme_examples.py`. A `python` block that cannot run in CI (cloud credentials, a cluster, missing files) must be preceded by a `<!-- skip-test: reason -->` line.

## Commit messages

Commits follow [Conventional Commits](https://www.conventionalcommits.org/): `type(scope): description`. release-please reads them to build the changelog and choose the next version.

| Type | Use for | In changelog |
| --- | --- | --- |
| `feat` | new behavior or capability | yes |
| `fix` | bug fix | yes |
| `perf` | performance improvement | yes |
| `revert` | reverting a previous commit | yes |
| `docs`, `build`, `chore`, `ci`, `refactor`, `style`, `test` | everything else | no |

The scope is optional and names the area: `core`, `config`, `cli`, `profiler`, `schema`, `exporters`, `generators`, `sql`, `pandas`, `polars`, `dask`, `duckdb`, `pyspark`, `ray`, `pyflink`, `athena`, `bigquery`, `snowflake`, `redshift`, `trino`, `doris`, `deps`.

Examples:

```text
fix(pandas): treat whitespace-only strings as empty in is_legit
feat(sql): add is_leap_year check to SQL engines
docs: clarify tolerance semantics for table-level rules
test(duckdb): cover is_between with inclusive bounds
fix(core)!: reject unknown check types instead of skipping them
```

A breaking change is marked with `!` after the type/scope, or with a `BREAKING CHANGE:` footer describing it. Keep the description short, lowercase and in the imperative mood. Add a body when the *why* is not obvious.

## Pull requests

### Title

Write the PR title as a **plain English sentence with no Conventional Commits prefix**:

- Good: `Fix is_legit on whitespace-only strings in pandas`
- Bad: `fix(pandas): is_legit on whitespace-only strings`

Why: when a PR is merged, GitHub can copy the PR title into the merge commit message. If it carried a `fix:`/`feat:` prefix, release-please would see it next to the real commits and list the same change twice in the changelog. The Conventional Commit messages on your individual commits are what drive releases. (Release and Dependabot PRs are the only exceptions.)

### Body

Use the pull request template. State what changed and why, close the issue with `Closes #N` (one per issue, e.g. `Closes #12`), and describe how you tested it. Only list tests you actually ran, and do not claim CI is green before it has run.

### Workflow

1. Fork the repository (or branch, if you have write access) and create a branch **from the latest `main`**.
2. Keep commits focused; each one should follow the commit convention above.
3. Keep your branch up to date by **rebasing onto `main`**:

   ```bash
   git fetch origin
   git rebase origin/main
   git push --force-with-lease
   ```

   Do not merge `main` into your branch: merge commits from `main` make the history noisy and are not accepted.
4. Do not squash your commits into one just to tidy up: the individual Conventional Commits are what release-please reads. Squash merges are never used on this repository; maintainers merge with a merge commit.
5. Leave **"Allow edits by maintainers"** enabled on the PR so maintainers can push small fixes if needed. Keeping the branch rebased onto `main` is the author's job.
6. Keep a PR to one logical change. Open separate PRs for unrelated work.

Maintainers review and merge. Please do not mark conversations as resolved on behalf of a reviewer.

## Tests

- **Every bug fix needs a regression test that fails before the fix** and passes after it. Mention in the PR how you confirmed it failed first.
- Behavior and semantics are defined in `docs/sumeh/core/rules.md`. A semantic change must update that specification and must hold on **every engine** advertised for the rule in `sumeh/core/rules/manifest.json`. The cross-engine tests are:
  - `tests/engines/test_advertised_check_types.py` (every advertised engine implements every advertised check type)
  - `tests/engines/test_cross_engine_conformance.py`
  - `tests/engines/test_sql_golden.py` with `tests/engines/data/sql_golden.json` (golden SQL output)
  - `tests/engines/test_sql_dialects.py`
- Tests must **not depend on the real current date**. Use the clock helper and freeze the date:

  ```python
  from sumeh.core.clock import frozen_today

  with frozen_today("2024-06-15"):
      ...  # is_today, is_t_minus_1, ... now see 2024-06-15
  ```

- Do not rely on network access or cloud credentials. Warehouse engines are tested through fakes (`tests/engines/sql_fakes.py`) and golden SQL.

## Adding a check type

1. Add an entry to `sumeh/core/rules/manifest.json`, with `engines` listing every engine that will implement it.
2. Implement it in each listed engine: the analyzer and registry entry under `sumeh/engines/<engine>/` (SQL engines share `sumeh/engines/sql_core/`).
3. Document the semantics in `docs/sumeh/core/rules.md` and the rule tables in `README.md` when user-facing.
4. Add tests for every engine, including the cross-engine and golden tests above.

## Dependencies and lockfiles

Dependencies are declared in `pyproject.toml`. CI installs from hash-locked files in `requirements/*.txt`, generated with `uv`. The exact `uv pip compile ...` command is recorded in the header of each file.

- Change a lockfile **only** when you change dependencies, by re-running the command from that file's header. Do not edit lockfiles by hand and do not regenerate them as a side effect of an unrelated change.
- Adding or raising a dependency needs a reason in the PR description.

## Releases

Releases are fully automated by [release-please](https://github.com/googleapis/release-please) from Conventional Commits on `main`, and **the maintainer decides when to ship** by merging the release PR. Contributors must never edit:

- the version in `pyproject.toml` or `sumeh/__init__.py`
- `CHANGELOG.md`
- `.release-please-manifest.json` or `release-please-config.json`

To request a specific version, ask the maintainer in the PR; do not try to force it yourself.
