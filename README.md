# HTFlow

Experimental dataflow runner built specifically to integrate with HTCondor. HTFlow analyses a set of HTCondor submit (JDL) files, infers file-transfer dependencies between them, and either converts the result into an HTCondor DAGMan file or executes the workflow directly.

**When it's useful:** you already have a set of HTCondor submit files that hand data to one another through `transfer_input_files`/`transfer_output_files`, and you want them run in the right order without hand-writing and maintaining a DAGMan file. HTFlow works out the ordering from the files themselves, so adding or rewiring a step means editing only that step's submit file.

---

## Quick Start

```bash
pip install -e .

# Convert a set of submit files into a DAGMan file
htflow convert pipeline.dag --jdl fetch.sub process.sub report.sub

# Or scan a directory for submit files
htflow convert pipeline.dag --dir ./jobs/

# Execute the workflow locally (manual engine)
htflow execute manual --jdl fetch.sub process.sub report.sub

# Or submit it as an HTCondor job that runs the engine for you
htflow submit htcondor --mode manual --jdl fetch.sub process.sub report.sub

# Inspect the dataflow
htflow show files --jdl fetch.sub process.sub report.sub
htflow show types --jdl fetch.sub process.sub report.sub

# Clean up the engine working directory
htflow cleanup
```

---

## Commands

| Command | Description |
|---|---|
| `convert [FILE]` | Write an HTCondor DAGMan file |
| `execute manual` | Run the workflow locally as subprocesses — through a local `condor_starter` when HTCondor is installed (see below) |
| `execute monitor` | Submit the workflow to a local HTCondor Schedd and watch it |
| `submit htcondor --mode manual` | Submit `execute manual` itself as an HTCondor **vanilla** universe job |
| `submit htcondor --mode monitor` | Submit `execute monitor` itself as an HTCondor **local** universe job |
| `show files` | Display all tracked files grouped by storage protocol |
| `show types` | List all `JobType` values declared in the submit files |
| `cleanup` | Remove the engine working directory (`flowman/`) |

See [`docs/cli.md`](docs/cli.md) for full flag and exit-code reference.

---

## Input Sources

At least one input source must be supplied to any command that processes JDL files:

| Flag | Description |
|---|---|
| `--jdl PATH [...]` | Explicit submit file paths. May be repeated (`--jdl a.sub --jdl b.sub`). |
| `--dir DIR [...]` / `-d` | Directory to scan for dataflow input sources (top-level only). May be repeated, same as `--jdl`. |

Both flags may be combined; duplicates are deduplicated with a warning.

`--dir` treats **every file** in the scanned directory as a JDL submit file by default — regardless of extension, including files with no extension at all — except for extensions with a specific parser override registered (see [`docs/sources.md`](docs/sources.md)). Each candidate is opened and parsed as an HTCondor submit description; files that fail to parse are skipped with a printed message rather than aborting the scan or being included as bogus nodes.

---

## Execution & Path Resolution

By default, relative paths inside a submit file (`executable`, `transfer_input_files`, etc.) resolve against **HTFlow's own current working directory** — not the directory the JDL file happens to live in:

- `htflow execute manual` spawns each task without changing directories.
- `htflow execute monitor` submits each task to HTCondor without changing directories.
- `htflow convert` writes `JOB` lines with each submit file's absolute path and no DAGMan `DIR` clause.

Pass `--relative-to-source` to restore the opposite behavior — each JDL's own directory becomes the base for its relative paths (a per-task `chdir` for `execute`, a DAGMan `DIR <directory>` clause for `convert`). Or pass `--resolve-from PATH` for a fundamentally different approach: instead of changing where anything runs, it rewrites each node's relative `transfer_input_files`/`transfer_output_files` entries in place to absolute paths under `PATH` (URLs and already-absolute entries are left alone). It never touches `executable`/`arguments` and never changes any working directory — `execute`/`convert` behave exactly as the default case once the rewrite is done. The two flags are mutually exclusive. All three behaviors are driven by a single shared `ExecutionConfig` object; see [`docs/config.md`](docs/config.md).

`execute manual` launches each task in one of two ways, chosen once per run and logged at `INFO`:

- **Through `condor_starter`** — by default, when `condor_submit` is on `PATH` and HTCondor's `STARTER` setting names a real binary, unless HTFlow is running as root (which a starter refuses to run jobs as). Each node's job ad is built with `condor_submit -dump` (no Schedd is contacted) and run by a hand-run `condor_starter`, so the JDL's `output`/`error`/`input`, `environment`, `getenv`, `log`, `initialdir` and the like are honored. Of HTFlow's own environment, the job gets `PATH`, `PYTHONPATH`, `HOME` and a few more (the ones DAGMan keeps), plus whatever its JDL's `getenv` asks for; `getenv = false` opts out, and container jobs only get what they ask for. `scheduler` universe jobs run as `local`; `grid`, `parallel` and `vm` jobs fail. Still nothing a Schedd/shadow provides: no file transfer, no `periodic_*`/`on_exit_*` policy.
- **Directly** — otherwise. Only `executable` and `arguments` are used, and the task inherits HTFlow's whole environment; everything else in the JDL (including `output`/`error`) is ignored.

The same JDL can therefore behave differently depending on whether HTCondor is installed where `execute manual` runs. Pass `--no-condor-starter` to always launch directly, or `--condor-starter` to require a starter (exit code **125** if none is usable, or when running as root). See [`docs/engines.md`](docs/engines.md#launch-modes).

`--relative-to-source` also governs where job-type-shape resolved submit files land — see [Engine Working Directory](#engine-working-directory) below. `--resolve-from` reuses that same resolved-file mechanism (writing a `.resolved` file only when a rewrite actually happened) but does not change its placement.

---

## Documentation

| Document | Contents |
|---|---|
| [`docs/cli.md`](docs/cli.md) | All commands, flags, and exit codes |
| [`docs/commands.md`](docs/commands.md) | CLI command dispatch architecture and how to add a new command |
| [`docs/dataflow.md`](docs/dataflow.md) | `HTCondorDataFlow` API and enforced assumptions |
| [`docs/engines.md`](docs/engines.md) | Engine lifecycle, locking, recovery, `ManualEngine`, and `MonitorEngine` |
| [`docs/sources.md`](docs/sources.md) | Input file collection architecture and extension guide |
| [`docs/config.md`](docs/config.md) | `ExecutionConfig` — shared dataflow/execution behavior settings |
| [`docs/dag.md`](docs/dag.md) | DAG data structure |
| [`docs/utils/directory.md`](docs/utils/directory.md) | `ChangeDir` context manager |
| [`docs/utils/naming.md`](docs/utils/naming.md) | `hash_name()` — content-addressed naming |
| [`docs/utils/starters.md`](docs/utils/starters.md) | Finding `condor_starter`s an earlier run left running |

---

## Engine Working Directory

When `execute` runs, it creates a `flowman/` directory in the current working directory containing:

- `flowman.lock` — exclusive file lock preventing concurrent engine runs
- `manual.state` — `manual` engine only: completion log used by `Recover()` to resume interrupted runs
- `nodes/<id>/` — `manual` engine through `condor_starter` only: each node's `job.ad` (from `condor_submit -dump`), `result.ad` (the starter's report of the job's exit), `StarterLog`, `starter.address` (the running starter's command address, which `Cleanup()` uses to shut it down), `starter.pid` (its pid, launch time and host, until HTFlow reaps it — if this run dies first, the next run waits for that starter to shut itself down), `off_fast.log` (the shutdown command's own errors), and the starter's private `condor_procd` pipe and log (it serves as the starter's `LOCK`/`RUN`)
- `execute/` — `manual` engine through `condor_starter` only: holds each running node's starter sandbox (`dir_<pid>/`, removed when its starter exits — or, for a starter that was killed instead, at the next `execute manual` run's start, once it is no longer running)
- `dataflow.shared.log` — `monitor` engine only: the real HTCondor job event log it submits every job's `dagman_log` into, and watches for `SUBMIT`/`JOB_TERMINATED`/`JOB_ABORTED`/`CLUSTER_REMOVE` events
- `produced/resolved/` — resolved submit files, created by `execute` **or** `convert` whenever a node's transfer lists change — from a `JobType` shape (see [Job Type Shapes](docs/dataflow.md#job-type-shapes)), from `--resolve-from` rewriting a relative entry to absolute, or both — and `--relative-to-source` isn't set. Only created when there's actually something to resolve.

Run `htflow cleanup` to remove this directory once a workflow is complete.

---

## Platform Support

HTFlow runs on Linux, macOS, and Windows. Every command depends on the `htcondor2`/`classad2` bindings — including `convert`/`show`, which only use them to parse JDL files, not to talk to a live Schedd — so they must be importable before anything works:

- **Linux**: `pip install htflow[htcondor]` (PyPI publishes `manylinux` wheels).
- **macOS**: no PyPI wheel is published; install HTCondor separately if you need the real bindings, or let the test suite's own mock stub stand in (see [`tests/README.md`](tests/README.md)).
- **Windows**: no PyPI wheel either — install HTCondor's own `.msi` (see [the HTCondor manual](https://htcondor.readthedocs.io/en/latest/apis/python-bindings/install.html)) and add its `lib\python` directory (e.g. `C:\condor\lib\python`) to `PYTHONPATH`.

On Windows specifically, `execute manual` also can't launch a POSIX shell script directly — Windows has no shebang-line/executable-bit interpretation, so a JDL with `executable = foo.sh` won't run without WSL/Git-Bash/Cygwin on `PATH`. Use a `.exe`/`.bat`/`.py` executable (or an interpreter as the executable with the script as an argument, the way this project's own test fixtures do) for `manual`-engine JDLs you intend to run natively on Windows.

---

See [`CONTRIBUTING.md`](CONTRIBUTING.md) for development setup and running tests.
