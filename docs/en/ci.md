<p align="center"><a href="../../README.md"><strong>AeroFlow Intelligence</strong></a> &nbsp; / &nbsp; <strong>English</strong> &nbsp;·&nbsp; <a href="../pt-BR/ci.md">Português (Brasil)</a></p>

# Continuous integration

The [CI workflow](../../.github/workflows/ci.yml) runs on pull requests targeting
`main`, on pushes to `main` and on manual runs. The README badge tracks
pushes to `main`. To check a proposed change, open **Checks** on its pull request.

## Four required checks

| Check | What it verifies |
| --- | --- |
| `Quality` | Ruff lint and formatting, then strict mypy on source and scripts. Type coverage of third-party libraries is limited. |
| `Tests (ubuntu-latest)` | Synthetic data pipeline, CLI, API and filesystem tests on Linux. |
| `Tests (windows-latest)` | The same suite on Windows, including the Windows file locking path. |
| `Build` | Build a source archive and wheel, check runtime dependencies and exercise the installed CLI and OpenAPI schema outside the checkout. |

The jobs run independently with Python 3.14 and uv 0.13.13. Tests use
temporary data and need no BTS files. Each OS saves its dependency cache
from the test job. Quality and Build reuse the Linux cache when available.

## Reproduce the checks locally

From the project root, use the Python and uv versions above. Run the same
commands on each operating system to exercise its filesystem behavior.

```shell
uv sync --locked
uv run --locked ruff check src tests scripts
uv run --locked ruff format --check src tests scripts
uv run --locked mypy --strict --follow-imports=silent --ignore-missing-imports src scripts
uv run --locked python scripts/run_pytest.py -q -rs
```

The [test runner](../../scripts/run_pytest.py) replaces `.pytest-output/pytest.log`
and creates a directory under `.pytest-runs/` for each run. It rejects
`--basetemp` overrides and reports cleanup failures. An abrupt exit can
leave temporary files behind. Check the skip reasons printed by `-rs`.

### Verify the installed package

Run this in Bash from a fresh clone on Linux. The first uv command changes
the checkout's virtual environment to runtime dependencies only. The last
checks run outside the source tree, so they exercise the installed wheel.

```bash
(
  set -e
  uv sync --locked --no-dev --no-install-project
  uv build
  uv pip install --no-deps dist/*.whl
  uv pip check
  source .venv/bin/activate
  cd "$HOME"
  aeroflow --version
  aeroflow --help
  python -I -c "from aeroflow.api import create_app; create_app().openapi()"
)
```

## Resolve a failed check

1. Open [CI runs](https://github.com/Davizzz88/project-aero-flow/actions/workflows/ci.yml), select the run for your commit
   and expand the failed step. For a test failure, open **Show test results**
   or download the matching `pytest-ubuntu-latest` or `pytest-windows-latest`
   log artifact from the run summary. Failed test logs are kept for seven days.
2. If `uv sync --locked` fails because the lockfile is stale, review the
   dependency changes, run `uv lock` and inspect the diff before committing.
   For a formatting failure, run `uv run --locked ruff format src tests scripts`
   and review the changes.
3. Push the fix to the PR branch. A new revision cancels an older run for
   that PR. For a manual check, choose **Actions → CI → Run workflow** and
   select the branch to test.

## Merge into main

Open a pull request and keep its branch up to date with `main`. Resolve
review conversations and wait for all four required checks on the current
revision. No additional reviewer approval is required. The rules apply to
administrators too. Direct pushes, force pushes and deletion of `main` are
blocked. After merging, check the new run on `main`. CI builds the package
without publishing it.
