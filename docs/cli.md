# `htflow` — Command Line Interface

## Synopsis

```
htflow [--log-level LEVEL | --no-log] [--log-file PATH] <command> [options]
```

---

## Global Flags

These flags apply to every command and must appear **before** the command name.

| Flag | Default | Description |
|---|---|---|
| `--log-level LEVEL` | `INFO` | Logging verbosity: `DEBUG`, `INFO`, `WARNING`, `ERROR`, `CRITICAL` |
| `--no-log` | off | Disable all logging output entirely (mutually exclusive with `--log-level`) |
| `--log-file PATH` | stdout | Write log output to a file instead of stdout |

---

## Input Source Flags

Most commands require at least one input source. At least one of the following flags must be provided, and together they must resolve to at least one JDL file. Failure to satisfy either condition exits with code **2**.

| Flag | Description |
|---|---|
| `--jdl PATH [PATH ...]` | One or more explicit HTCondor submit files. May be repeated (`--jdl a.sub --jdl b.sub`); values across all occurrences are combined. |
| `--dir DIR [DIR ...]` / `--directory` / `-d` | One or more directories to scan for dataflow input sources (top-level only). May be repeated, same as `--jdl`. |

If the same JDL file is discovered through more than one source, it is included once and a warning is logged.

`--dir` treats every file in the scanned directory as a JDL submit file by default (regardless of extension, including files with no extension), except for extensions with a specific parser override registered — see [`htflow.sources`](sources.md). Files that fail to parse as an HTCondor submit description are skipped with a printed message rather than aborting the scan.

---

## Path Resolution Flags

`--relative-to-source` and `--resolve-from` are mutually exclusive — passing both exits with code **2**. They take fundamentally different approaches: `--relative-to-source` changes *where a job runs from*; `--resolve-from` rewrites *the submit file's own content* and never changes any working directory.

| Flag | Default | Description |
|---|---|---|
| `--relative-to-source` | off | Resolve relative paths in a submit file against that submit file's own directory instead of HTFlow's current working directory. |
| `--resolve-from PATH` | none | Rewrite relative `transfer_input_files`/`transfer_output_files` entries in a submit file to absolute paths anchored at `PATH`. `PATH` must be an absolute path to an existing directory, or the command exits with code **2**. |

By default (neither flag set), relative paths inside a submit file (`executable`, `transfer_input_files`, etc.) resolve against HTFlow's own cwd — `execute` spawns tasks without changing directories, and `convert` writes `JOB` lines with each submit file's absolute path and no DAGMan `DIR` clause.

Passing `--relative-to-source` restores the opposite: each JDL's own directory becomes the base for its relative paths (a per-task `chdir` for `execute`, a DAGMan `DIR <directory>` clause for `convert`). It also governs where job-type-shape resolved submit files are written — see the `convert` section below.

Passing `--resolve-from PATH` instead rewrites each node's `transfer_input_files`/`transfer_output_files` entries in place: relative, non-URL entries become absolute paths under `PATH`; URLs and already-absolute entries are left untouched. This produces a `.resolved` submit file exactly like job-type-shape resolution does (only when something actually changed), reusing the same centralized placement under `flowman/produced/resolved/` — `--resolve-from` does not change that placement. It never touches `executable` or `arguments`, never changes any process's working directory, and has no effect on `--jdl`/`--dir`/`--job-shapes` input discovery. Once the rewrite is done, `execute` and `convert` behave exactly as in the default case (no chdir, no `DIR` clause).

Full details: [`docs/config.md`](config.md).

---

## Job Type Shapes Flag

| Flag | Default | Description |
|---|---|---|
| `--job-shapes PATH` | none | JSON file containing job type shape definitions (see [`docs/dataflow.md`](dataflow.md#job-type-shapes)). |

This is a shared flag accepted by `convert`, `execute`, and `show` (both the `files` and `types` views) — every command that builds a dataflow. It is not accepted by `cleanup`, which never builds a dataflow.

---

## Undocumented Flags

| Flag | Default | Description |
|---|---|---|
| `--node-name-length LENGTH` | `16` | Length (hex characters) of the content-addressed node names `HTCondorDataFlow` assigns — see [`docs/dataflow.md`](dataflow.md#node-naming). Must be between `4` and `64`, or the command exits with code **2**. Deliberately suppressed from `--help` output (`argparse.SUPPRESS`) since it's an internal tuning knob, not something most users need to touch. |

Shared by the same commands as `--job-shapes` above.

---

## Mode-Specific Flags

Some flags only apply to particular engine modes. `execute ENGINE` and `submit htcondor --mode MODE` check them the same way: giving one with a mode it doesn't apply to exits with code **125**, naming the flag and the modes it does apply to, before anything else happens. An empty value (e.g. `--container "$UNSET"`) counts as not given.

| Flag | Modes | Accepted by |
|---|---|---|
| `--condor-starter`, `--no-condor-starter` | `manual` | `execute`, `submit htcondor` (forwarded to the inner `execute`) |
| `--no-shared-fs` | `manual` | `submit htcondor` |
| `--container IMAGE` | `manual` | `submit htcondor` |

See [`docs/commands.md`](commands.md#mode-specific-flags) for how these are declared.

## Commands

### `htflow convert [FILE]`

Convert the dataflow into an HTCondor DAGMan file.

```
htflow convert [FILE] --jdl a.sub b.sub [--job-shapes shapes.json]
htflow convert [FILE] --dir ./jobs/
```

| Argument | Description |
|---|---|
| `FILE` | Output DAG filename (default: `dataflow.dag`) |

Also accepts the shared [`--job-shapes PATH`](#job-type-shapes-flag) flag.

Prints the path of the written DAG file on success.

If a job-type shape or `--resolve-from` changes a node's transfer lists, `convert` writes a resolved submit file — by default under `flowman/produced/resolved/` (created only if needed), or beside the original JDL under `--relative-to-source`. This is the one case where `convert` touches `flowman/` even though it never acquires the engine lock or writes state.

---

### `htflow execute ENGINE`

Execute the dataflow using the specified engine.

```
htflow execute manual --jdl a.sub b.sub [--interval SECONDS] [--max-active-nodes N] [--condor-starter | --no-condor-starter]
htflow execute manual --dir ./jobs/
htflow execute monitor --jdl a.sub b.sub [--interval SECONDS] [--max-active-nodes N]
```

| Argument | Description |
|---|---|
| `ENGINE` | Engine to use — `manual` (local subprocesses) or `monitor` (submits to a local HTCondor Schedd and watches it) — see [`docs/engines.md`](engines.md) |
| `--interval SECONDS` | Polling interval in seconds (default: `1.0`) |
| `--max-active-nodes N` | Maximum number of nodes actively executing at once, enforced identically by every engine (default: `100`). `-1` = unlimited, `0` = execute no nodes, `N` = cap at `N`. Any other value (e.g. a value below `-1`) exits with code **2**. See [`docs/config.md`](config.md) / [`docs/engines.md`](engines.md). |
| `--condor-starter`, `--no-condor-starter` | `manual` engine only. Enable/disable launching nodes through a local `condor_starter`, which honors much more of each JDL than launching its `executable` directly. Default (neither): use one when a usable one is found, unless running as root. `--condor-starter` makes it required — the command exits with code **125** if none is usable, or when running as root. Given with another engine, the command exits with code **125** (see [Mode-specific flags](#mode-specific-flags)). See [Launch modes](engines.md#launch-modes). |

Also accepts the shared [`--job-shapes PATH`](#job-type-shapes-flag) flag.

By default, each task runs with HTFlow's own current working directory; pass `--relative-to-source` to run each task from its own JDL's directory instead. `--resolve-from PATH` never changes the task's working directory — it rewrites relative `transfer_input_files`/`transfer_output_files` entries to absolute paths under `PATH` ahead of time instead (see [Path Resolution Flags](#path-resolution-flags) above).

The engine acquires an exclusive lock on `flowman/flowman.lock` before starting. If another engine is already running (lock held), the command exits immediately with code **75**.

On `SIGINT` or `SIGTERM`, the engine's running tasks are stopped and the lock is released before exit: `manual` stops its running subprocesses first (see [`ManualEngine.Cleanup()`](engines.md#cleanup)); `monitor` removes its submitted jobs from the schedd first. Any other end — `SIGHUP` (e.g. the terminal closing), `SIGBREAK` (Ctrl+Break on Windows), `SIGKILL`, or an unexpected error escaping the run loop — skips that cleanup: `monitor`'s submitted jobs stay queued for a later run to recover, and `manual`'s `condor_starter`s notice HTFlow is gone and shut themselves down, killing their jobs (within about 5 seconds on POSIX, at once on Windows; see [Orphaned starters](engines.md#orphaned-starters)). Cleanup runs at most once: a further signal while it is in progress (which, with `condor_starter`s shutting down cleanly, can take a while) is logged and ignored rather than abandoning it partway. A signal that arrives while the engine is launching tasks is acted on as soon as that launch finishes, so no task is started but missed by the cleanup. That holds even if the launch fails: the error is logged and the interrupt still wins. Both engines stop launching (or submitting) further tasks as soon as such a signal arrives, and `manual` kills a `condor_submit -dump` already running for a node (within about 0.1 seconds), failing that one node. A signal arriving once the run has finished is ignored, so it can't replace the run's own exit code. A signal HTFlow was started with ignored stays ignored — e.g. `SIGINT` for a background job of a non-interactive shell.

`manual` writes state to `flowman/manual.state` as nodes complete, allowing a future run to resume from where the interrupted run left off. `monitor` instead watches (and, on restart, replays) the real HTCondor job event log at `flowman/dataflow.shared.log` — every job it submits writes there in addition to whatever `log` its own JDL sets.

---

### `htflow submit BACKEND`

Submit the workflow as a managed job to the given backend, rather than executing it directly in the current process. Each backend has its own subparser with its own flags.

#### `htflow submit htcondor --mode {manual,monitor}`

Submits an HTCondor job that itself runs `htflow execute <mode>` against the same dataflow, instead of running the engine in the current process:

```
htflow submit htcondor --mode manual --jdl a.sub b.sub [--interval SECONDS] [--no-shared-fs] [--container IMAGE] [--condor-starter | --no-condor-starter] [--dry-run]
htflow submit htcondor --mode monitor --dir ./jobs/ [--interval SECONDS] [--dry-run]
```

| Argument | Description |
|---|---|
| `--mode {manual,monitor}` | **Required.** Which engine to run inside the submitted job — `manual` runs as a **vanilla** universe job; `monitor` runs as a **local** universe job (so it runs on the submit machine itself and, via `_CONDOR_JOB_AD`, tags every job it in turn submits with `My.ManagerId` set to its own `ClusterId` — see [`docs/engines.md`](engines.md#monitorengine)). |
| `--interval SECONDS` | Polling interval passed through to the inner `htflow execute` (default: `1.0`) |
| `--no-shared-fs` | `--mode manual` only. Don't assume a shared filesystem with the execute node: really transfers root/JDL/job-shapes files in and leaf files + `flowman/` back out via `transfer_input_files`/`transfer_output_files`, instead of assuming they're already there. |
| `--container IMAGE` | `--mode manual` only. Sets `container_image`, making the job a container job. |
| `--condor-starter`, `--no-condor-starter` | `--mode manual` only. Forwarded as-is to the inner `htflow execute manual` (see [`execute`](#htflow-execute-engine)); neither is forwarded when neither is given, so the inner engine uses a `condor_starter` when the execute node has a usable one. |
| `--dry-run` | Print the generated HTCondor submit description instead of submitting it. Touches nothing on disk — `flowman/` is only created once a submission actually happens (see below). |
| `--submit-output PATH` | Where the submitted job's own stdout goes (default: `flowman/submit.<mode>.debug`) |
| `--submit-error PATH` | Where the submitted job's own stderr goes (default: same file as `--submit-output`, matching the default's own combined stream) |
| `--submit-log PATH` | Where the submitted job's own HTCondor event log goes (default: `flowman/submit.<mode>.log`) |
| `-a, --append KEY VALUE` | Add a raw `KEY = VALUE` submit command, applied **after** everything else — overrides any key htflow itself sets, including `universe`/`batch_name`/mode defaults. Repeatable; a later `--append` of the same `KEY` wins. |
| `-p, --prepend KEY VALUE` | Add a raw `KEY = VALUE` submit command, applied **before** everything else — htflow's own defaults win over it if the same `KEY` is set elsewhere (use `--append` to force an override instead). Repeatable. |

Also accepts the shared [`--job-shapes PATH`](#job-type-shapes-flag) and [Path Resolution Flags](#path-resolution-flags), forwarded to the inner `htflow execute <mode>` invocation exactly as given (all `--jdl`/`--dir`-resolved files are passed through as absolute paths — or, under `--no-shared-fs`, their transferred basenames — so the submitted job doesn't depend on its own working directory to find them).

`-a`/`--append` and `-p`/`--prepend` are an escape hatch for pool-specific submit commands `htflow` doesn't otherwise know about (`requirements`, `+WantFlocking`, `request_gpus`, ...) — layered onto the description as plain dict entries in this order: `--prepend` values seed the description, then every key `htflow` itself computes (`executable`, `arguments`, `output`/`error`/`log`, the mode's own `universe`/transfer/`getenv` settings, `container_image`) is applied on top, then `--append` values are applied last. A value is inserted verbatim — `htflow` does not quote it, so a string literal needs its own quotes (e.g. `--append requirements '(OpSys == "LINUX")'`).

`flowman/` (the default location for `--submit-output`/`--submit-error`/`--submit-log`, and where `--no-shared-fs`'s `manual.state` comes back via `transfer_output_files`) is created lazily, right before the job is actually handed to the schedd — not while the submit description is being built, and never under `--dry-run`.

The generated submit description runs `python -m htflow execute <mode> ...` (`executable` resolved via `PATH` to the `python`/`python3` interpreter, not the `htflow` console-script entry point itself — that's a POSIX shebang script vs. a compiled `.exe` launcher on Windows, while `python -m htflow` means the same thing on both). Everything else about the job's execution environment is assembled per mode (`htflow/commands/submit/htcondor.py`'s `MODE_DEFAULTS`), not uniformly, because the two universes give different guarantees:

- **`monitor`** (`_local_universe_defaults()`): local universe runs on the AP by construction — always the same host as `htflow submit` itself. `should_transfer_files = NO`, `transfer_executable = false`, and `initialdir` set to the submitting directory are simply facts about local universe, not assumptions.
- **`manual`** (`_vanilla_universe_defaults()`): vanilla universe is matched to whatever execute node satisfies `requirements`, with no guarantee it resembles the submit machine. Its default branch uses the same settings, but here they're an *assumption* that the pool shares a filesystem and environment with the submit host (true on CHTC's own pools, not guaranteed in general). `--no-shared-fs` opts out of that assumption instead.

Both universes need `htcondor2`/`classad2` importable inside the submitted job itself (to parse the inner JDL, or to talk to a live `htcondor2.Schedd()`), so whenever the job is guaranteed to run in the submitter's own environment — always for `monitor`, and for `manual` outside `--no-shared-fs` — a scoped `getenv` (not `getenv = true`) forwards `CONDOR_CONFIG`/`PYTHONPATH`/`PATH`/etc, loosely mirroring DAGMan's own manager-job `getenv` filter (`src/condor_utils/dagman_utils.cpp`). `--no-shared-fs` forwards none of it: a genuinely different execute node shouldn't inherit the submit host's own config/bindings paths. Prints the submitted cluster id on success.

If no `python`/`python3` can be found on `PATH`, the dataflow itself is invalid (same checks as `execute`/`convert`), or a mode-specific flag (`--no-shared-fs`, `--container`, `--[no-]condor-starter` — all `--mode manual` only) is given with another mode (see [Mode-specific flags](#mode-specific-flags)), the command exits with code **125** before ever touching the schedd.

---

### `htflow show files`

Display all files tracked in the dataflow, grouped by storage protocol.

```
htflow show files --jdl a.sub b.sub
htflow show files --dir ./jobs/
```

Output columns:

| Column | Description |
|---|---|
| `Gen` | `T` if the file is produced by a node in this dataflow; `-` if it is an external input |
| `Consumers` | Number of nodes that consume this file as input |
| `File` | File path or URL |

Files are grouped by protocol header (e.g. `CEDAR files in dataflow`, `OSDF files in dataflow` — only the protocol name is uppercased). Local files are grouped under `CEDAR`.

Also accepts the shared [`--job-shapes PATH`](#job-type-shapes-flag) flag.

---

### `htflow show types`

List all distinct `JobType` values declared across the provided JDL files.

```
htflow show types --jdl a.sub b.sub
htflow show types --dir ./jobs/ --job-shapes shapes.json
```

Also accepts the shared [`--job-shapes PATH`](#job-type-shapes-flag) flag.

---

### `htflow cleanup`

Remove the engine working directory (`flowman/`), including any `produced/resolved/` files written by `execute` or `convert`.

```
htflow cleanup
```

No `--jdl` or `--dir` flags are needed or accepted.

If another engine is currently running (lock held), or a `condor_starter` left by an `execute manual` that died is [still shutting down](engines.md#orphaned-starters), cleanup refuses and exits with code **75**. One left by a run on another host can't be checked on, so cleanup only warns about it. If `flowman/` does not exist, a message is printed and the command exits successfully.

---

## Exit Codes

| Code | Meaning |
|---|---|
| `0` | Success |
| `1` | One or more workflow tasks failed during `execute`, or `execute` was interrupted via `SIGINT`/`SIGTERM` |
| `2` | Invalid command-line arguments (bad flag values, unknown flags) or no JDL files found |
| `75` | Engine already running — lock is held by another process — or, for `cleanup`, a `condor_starter` an earlier `execute manual` left running is still shutting down |
| `125` | Setup or configuration failure — bad file, assumption violation, a mode-specific flag given with another mode, `execute manual --condor-starter` with no usable `condor_starter` or as root, a `condor_starter` an earlier `execute manual` left running that doesn't shut down in time, or `htflow` invoked with no subcommand at all |
