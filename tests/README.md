# HTFlow Test Suite

## Setup

Create and activate a virtual environment from the project root:

```sh
python3 -m venv .venv
source .venv/bin/activate
```

Install the package in editable mode along with `pytest` and `pytest-timeout` (required -- `test_monitor.py`/`test_submit.py` use it as a hang-safety watchdog around real Schedd calls):

```sh
pip install -e .
pip install pytest pytest-timeout
```

> **Note:** Some tests exercise the real `htcondor` Python package. It only publishes Linux wheels (no arm64 macOS build), so install it where available:
> ```sh
> pip install -e ".[htcondor]"
> ```
> If it isn't importable, `conftest.py` transparently injects a minimal mock so the suite still runs. Every `pytest` run prints which one was used via a report header line (`htcondor2 bindings: REAL package (...)` or `MOCK stub (...)`).
>
> The mocks only implement what tests actually exercise: `htcondor2.Submit` and an empty `htcondor2.param` (every setting undefined), and `classad2.parseOne`/`parseNext`/`ExprTree` plus a `ClassAd` (constructible from a `dict`) with `get`/`[]`/`printOld` for old-format ads (used by `ManualEngine`'s starter mode). Anything else on either module is a bare `MagicMock`, so code that starts using more of `classad2` (or `htcondor2`) under unit test needs the stub extended to match the real bindings' behavior.

---

## Running Tests

### CTest

From the `tests/` directory:

```sh
mkdir build && cd build
cmake ..
make
ctest
```

Run with verbose output:

```sh
ctest -V
```

Run a specific test by name:

```sh
ctest -R test_change_directory
```

CTest test names match the file stems: `test_dag`, `test_dataflow`, `test_change_directory`, `test_cli`, `test_config`, `test_execute`, `test_filelock`, `test_sources`, `test_naming`, `test_starters`, `test_monitor`, `test_submit`, `test_dagman`, `test_manual_starter`. `test_monitor`, `test_submit`, and `test_dagman` all skip gracefully under `ctest` if no HTCondor Schedd is reachable, and `test_manual_starter` if no local `condor_starter` is found — see below for making that a hard failure instead.

Each `ctest` target also carries a `LABELS` property mirroring the pytest markers below, so you can filter by category instead of by name. Labels are per-file, since `ctest` targets are whole files:

| Target | LABELS |
|---|---|
| `test_monitor`, `test_submit`, `test_dagman` | `integration;live;condor;slow` |
| `test_manual_starter` | `integration;live;condor;slow` |
| `test_dataflow` | `unit;regression;fast` |
| the other 9 | `unit;fast` |

```sh
ctest -L unit               # every file except test_monitor/test_submit/test_dagman/test_manual_starter
ctest -L integration        # only test_monitor, test_submit, test_dagman, and test_manual_starter
ctest -L live               # same as -L integration here
ctest -L condor             # same again -- HTCondor is the only live backend this suite has
ctest -L regression         # test_dataflow (whole file; see below)
ctest -L slow               # test_monitor, test_submit, and test_dagman
ctest -LE live              # everything except the tests needing a real HTCondor installation
```

`test_dataflow` is mostly `unit`, with only its `TestEndToEndTopologies` class actually `regression` at the pytest level -- file-granular `ctest` labels can't carve that subset out, so `-L regression` runs the whole file. Use `pytest -m regression` for per-test granularity.

---

### pytest (manual)

From the `tests/` directory:

```sh
pytest
```

Run a single test file:

```sh
pytest test_change_directory.py -v
```

---

### `test_monitor.py` / `test_submit.py` / `test_dagman.py` (require a live HTCondor Schedd)

`test_monitor.py` exercises `MonitorEngine` end-to-end against a real, reachable `htcondor2.Schedd()` (e.g. a local `minicondor`) -- unlike the rest of the suite, it submits and watches actual HTCondor jobs. `test_submit.py` does the same for `htflow submit htcondor`: it submits the real wrapper job (`--mode manual` as vanilla universe, `--mode monitor` as local universe) and, for `--mode monitor`, the real inner job the wrapper itself submits, then reads both jobs' actual `ExitCode` back from `condor_schedd.history()` rather than from `htflow submit`'s own process exit code (which only reflects the submission succeeding, not the job's eventual result). `test_dagman.py` goes one level further: it generates a flowman node's own submit file via the real `htflow submit htcondor --dry-run` (exactly as a user would) and then drives it with real DAGMan -- submitted through the htcondor2 API (`Submit.from_dag()` + `Schedd.submit()`, the library equivalent of `condor_submit_dag`) rather than shelling out to that CLI tool -- across several topologies -- linear, a flowman node whose own inner flow is a diamond, two independent flowman nodes as DAG siblings, failure propagation through a flowman node, `RETRY`-driven recovery, `--no-shared-fs`, and two-layer `--mode monitor` orchestration (DAGMan -> flowman -> further real HTCondor jobs). It's the only file in this suite that drives a real DAG, and it caught a real bug: `transfer_input_files` entries built from a relative `--dir`/root path weren't resolved to absolute, so a flowman `.sub` file broke the moment DAGMan submitted it from a different directory than `htflow` itself ran in to generate it. If no Schedd is found, all three files **skip** by default so the rest of the suite still runs; set `HTFLOW_REQUIRE_CONDOR=1` to make a missing Schedd a hard failure instead. `.github/workflows/live-condor-tests.yml` does exactly this on two real pools, so a broken/missing Schedd fails CI instead of silently skipping the tests: a `minicondor` on AlmaLinux 10, and a personal HTCondor pool installed via the Windows MSI on `windows-latest`.

```sh
HTFLOW_REQUIRE_CONDOR=1 pytest tests/test_monitor.py tests/test_submit.py tests/test_dagman.py -q
```

Because each test is mostly waiting on real daemon round trips (submit, schedule, run, report back), it's I/O-bound rather than CPU-bound -- a good fit for parallelizing across processes even without extra cores. Install `pytest-xdist` and run with `-n`:

```sh
pip install pytest-xdist
pytest -n auto tests/test_monitor.py tests/test_submit.py tests/test_dagman.py -q
```

`CMakeLists.txt` detects `pytest-xdist` at configure time and adds `-n auto` to these three `ctest` targets automatically when it's installed (falling back to sequential, with a `message(STATUS ...)` note, when it isn't) -- so a plain `ctest` run gets this speedup for free, no flag needed. This parallelizes *within* each file's own `pytest` invocation (worker processes pulling from the same item queue), not by splitting any of them into more `ctest` targets.

Each test uses its own isolated `tmp_path` (own `flowman/` lock directory, own batch name), so they don't collide when run concurrently against the same Schedd.

If individual runs still feel slow, `pytest -v --durations=0 tests/test_monitor.py` prints a per-test timing breakdown, which is the fastest way to see whether the cost is spread evenly or concentrated in specific tests.

---

### `test_manual_starter.py` (requires a local HTCondor installation)

`test_manual_starter.py` runs `ManualEngine` end-to-end through a real local `condor_starter`, with each node's job ad built by a real `condor_submit -dump` (see [`docs/engines.md`](../docs/engines.md#launch-modes)). No Schedd or other daemon is involved, but `condor_submit` must be on `PATH` and HTCondor's `STARTER` setting must name a real binary, and the real `htcondor2`/`classad2` bindings must be importable (`Cleanup()` sends each starter its shutdown command from a child Python process that imports them -- with only the mock stubs, every clean shutdown would fail and fall back to a kill); every test requests the `real_condor_starter` fixture, which skips (or fails, under `HTFLOW_REQUIRE_CONDOR=1`) when they don't. It's tagged `live` like the Schedd tests, so `.github/workflows/live-condor-tests.yml` runs it on both of its real pools (Linux and Windows).

Every other test runs `ManualEngine` with its direct-launch fallback regardless of what's installed: an autouse fixture in `conftest.py` replaces `htflow.engines.manual._find_starter()` with one that finds nothing, unless the test requests `real_condor_starter`. It also makes `_running_as_root()` false, so tests that fake a starter work when the suite is run as root. `test_execute.py` covers the starter path's own logic with `condor_submit`/`condor_starter` mocked out.

```sh
HTFLOW_REQUIRE_CONDOR=1 pytest tests/test_manual_starter.py -q
```

Its `TestManualEngineContainerThroughStarter` class is opt-in on top of that: it runs container-universe nodes under Apptainer, so it needs Linux, Apptainer configured for HTCondor (its `SINGULARITY` setting naming a real binary), and an image containing `/bin/sh` named by `HTFLOW_TEST_CONTAINER_IMAGE` (a `.sif` path, an image directory, or a `docker://` reference). Without all three it skips -- even under `HTFLOW_REQUIRE_CONDOR=1`, since no CI pool provides them yet.

```sh
HTFLOW_TEST_CONTAINER_IMAGE=docker://alpine:3.20 pytest tests/test_manual_starter.py -k Container -q
```

---

### Markers

Every test is auto-tagged along four independent axes by a `pytest_collection_modifyitems` hook in `conftest.py` -- no need to mark a new test by hand:

| Axis | Values | Default | Auto-applied when |
|---|---|---|---|
| kind | `unit`, `regression`, `integration` | `unit` | `integration`: uses `condor_schedd` or `real_condor_starter`. `regression`: never auto-applied -- add `@pytest.mark.regression` by hand for a test guarding a fixed bug (e.g. `test_dataflow.py::TestEndToEndTopologies`, `test_submit.py::test_inner_job_tagged_with_manager_id`, `test_monitor.py::test_private_log_not_clobbered`). |
| liveness | `live` | (unset) | uses `condor_schedd` (requires a real, reachable HTCondor Schedd) or `real_condor_starter` (requires a local `condor_starter`). |
| backend | `condor` | (unset) | uses `condor_schedd` or `real_condor_starter`; always alongside `live`, never alone. Names *which* live backend -- currently identical to `live` since HTCondor is the only one. |
| speed | `fast`, `slow` | `fast` | nominal runtime, not what's tested -- `slow` is 10s+. Auto-applied to `condor_schedd` tests (a real backend round trip is never sub-10s) and `real_condor_starter` tests (real jobs, some waited on to start or shut down); mark any other slow test by hand. |

Axes aren't strictly exclusive -- a test can be `regression` and `integration`/`live`/`condor`/`slow` at once (all three regression examples above are).

Select or exclude by marker directly:

```sh
pytest -m live                   # only the tests needing a real HTCondor installation
pytest -m "not live"             # everything except them (works with no HTCondor installed at all)
pytest -m unit                   # fast, isolated tests only
pytest -m regression             # tests guarding a specific fixed bug
pytest -m "not slow"             # skip anything that takes 10+ seconds
```

CI picks up a future live-Schedd test file the same way: `.github/workflows/live-condor-tests.yml` selects by the `live` marker, not by filename.
