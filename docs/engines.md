# `htflow.engines` — Execution Engines

Engines drive the execution of a dataflow DAG produced by `HTCondorDataFlow`. Each engine implements a common lifecycle interface defined by the abstract `Engine` base class.

---

## `EngineExecutionError`

Raised for known, user-actionable engine failures — specifically when the engine cannot acquire the working-directory lock because another instance is already running. This is distinct from unexpected exceptions, which propagate as-is for debugging.

```python
from htflow.engines.engine import EngineExecutionError
```

The CLI exits with code **75** when this error is raised during engine startup.

## `EngineSetupError`

Raised during engine startup when the engine can't run as configured — currently only by `ManualEngine`, when `ExecutionConfig.condor_starter` is `True` (`--condor-starter`) and no usable `condor_starter` is found or HTFlow is running as root (see [Launch modes](#launch-modes)), or when a `condor_starter` an earlier run left running doesn't shut down in time (see [Orphaned starters](#orphaned-starters)).

```python
from htflow.engines.engine import EngineSetupError
```

The CLI exits with code **125** when this error is raised during engine startup.

---

## `Engine` (Abstract Base Class)

`htflow.engines.engine.Engine` defines the interface that all engines must implement.

### Class Methods

| Method        | Returns  | Description                                                        |
|---------------|----------|--------------------------------------------------------------------|
| `work_dir()`  | `Path`   | Returns the engine working directory path (`flowman/` by default) |
| `lock_file()` | `Path`   | Returns the lock file path (`work_dir() / "flowman.lock"`)        |

These are class methods so tooling (such as `htflow cleanup`) can locate engine paths without instantiating an engine.

### Constructor

```python
Engine(config: Optional[ExecutionConfig] = None)
```

Every engine accepts a shared `ExecutionConfig` (see [`htflow.config`](config.md)) — static configuration controlling dataflow/execution behavior. It is exposed as `self.config` and defaults to `ExecutionConfig()` when omitted.

It also sets `self.interrupt_pending = False`. `htflow execute` sets it to `True` when an interrupt arrives during `Execute()`, which it acts on (via `Cleanup()`) once `Execute()` returns; an engine's `Execute()` may check it to stop launching tasks that `Cleanup()` would only stop again — both `ManualEngine.Execute()` and `MonitorEngine.Execute()` do.

### Locking

`Engine.__init__()` creates the working directory and stores `self.config`, but does **not** itself acquire the lock. Each concrete engine is responsible for calling `AcquireLock()` explicitly — `ManualEngine.__init__()`, for example, calls `super().__init__(config)` and then `self.AcquireLock()` before its own state setup runs.

`AcquireLock()` uses a **non-blocking** exclusive file lock (`LOCK_EX | LOCK_NB`). If the lock is already held by another process, it raises `EngineExecutionError` immediately rather than blocking. This means attempting to run two engines against the same working directory is an immediate, clean failure rather than a silent wait.

`ReleaseLock()` is called automatically when execution completes normally (inside `Terminate()`) or when `Cleanup()` is invoked on interruption (see [`htflow execute`](cli.md#htflow-execute-engine)).

### Lifecycle Methods

An engine's run loop calls these methods in order:

| Method        | Description                                                               |
|---------------|---------------------------------------------------------------------------|
| `Recover()`   | Restore state from a previous interrupted run before execution begins     |
| `Bootstrap()` | One-time initialisation — enqueue the first batch of ready nodes          |
| `Execute()`   | Launch the next batch of ready nodes                                      |
| `Update()`    | Poll running nodes and transition their state based on exit status        |
| `Terminate()` | Check whether execution is complete; returns an exit code or `None`      |
| `Cleanup()`   | Emergency teardown — kill remaining processes, release resources          |

A minimal run loop:

```python
engine.Recover()
engine.Bootstrap()
while (code := engine.Terminate()) is None:
    engine.Execute()
    engine.Update()
# Terminate() handles lock release on normal exit
# Cleanup() is called on interruption (SIGINT/SIGTERM), at most once
```

---

## `NodeState`

`htflow.engines._internal.NodeState` is an enum of the node execution states shared across every engine's node wrapper:

| State     | Description                                                           |
|-----------|-----------------------------------------------------------------------|
| `BLOCKED` | Waiting for one or more parent nodes to complete                      |
| `READY`   | All parents have succeeded; queued for execution                      |
| `ACTIVE`  | Task is running                                                       |
| `SUCCESS` | Task completed successfully (terminal)                                |
| `FAILURE` | Task failed, or failed to launch (terminal)                           |
| `ORPHAN`  | A parent or ancestor failed; this node will never run (terminal)      |

```
BLOCKED ──► READY ──► ACTIVE ──► SUCCESS
   │           │          │
   └───────────┴──────────┴──► FAILURE
                               ORPHAN
```

State transitions are validated by the `state` setter — setting an illegal transition raises `RuntimeError`.

---

## `NodeInternal` (Abstract Base Class)

`htflow.engines._internal.NodeInternal` wraps a `dag.Node` with the execution-state bookkeeping common to every engine — state transitions, parent/child notification, and failure/orphan propagation. Concrete engines subclass it and implement `Execute()` for their own task-launching mechanism; `ManualNode` and `MonitorNode` (below) are the current subclasses.

### Constructor

```python
NodeInternal(node: dag.Node, config: Optional[ExecutionConfig] = None)
```

Validates that `node` is a `dag.Node`, starts the node in `NodeState.BLOCKED`, and seeds `_waiting_on` from `node.parents`.

### Properties

| Property  | Type              | Description                             |
|-----------|-------------------|------------------------------------------|
| `failure` | `Optional[str]`   | The reason passed to `Fail()`, if any     |
| `jdl`     | `Path`            | This node's original JDL path             |
| `state`   | `NodeState`       | Current state; the setter validates transitions (see [`NodeState`](#nodestate)) |

### Key Methods

| Method                          | Description                                                                              |
|---------------------------------|--------------------------------------------------------------------------------------------|
| `IsBlocked/Ready/Active()`      | State predicates                                                                         |
| `IsFailed/IsSuccess/IsOrphan()` | Terminal state predicates                                                                |
| `IsTerminal()`                  | `True` when in `SUCCESS`, `FAILURE`, or `ORPHAN`                                        |
| `Notify(parent_id)` → `bool`   | Called when a parent succeeds; returns `True` when all parents have reported in          |
| `Done(dag)`                     | Transitions to `SUCCESS` and notifies children, readying any that are now unblocked      |
| `Fail(dag, reason)`             | Transitions to `FAILURE` and orphans all children                                        |
| `Orphaned(dag)`                 | Recursively marks this node and all descendants as `ORPHAN`                             |
| `Execute(**kwargs)`             | **Abstract.** Subclasses implement how the node's task is actually launched; `**kwargs` lets different engines accept different launch-time arguments (`ManualNode.Execute()` takes none, `MonitorNode.Execute()` requires `schedd` plus the engine's submission options — see below) |

---

## `DagInternal` (Abstract Base Class)

`htflow.engines._internal.DagInternal` is the counterpart to `NodeInternal` at the DAG level: the engine-agnostic bookkeeping every engine attaches to `dag.internal` (see [`docs/dataflow.md`](dataflow.md#node-naming) for why `generate()` itself never sets this). It tracks which node ids are ready to run and which are currently active, and defines the one hook concrete engines must implement to say what "ready" means for their own node type.

### Constructor

```python
DagInternal()
```

Initializes `ready_nodes`/`active_nodes` as empty sets.

### Properties

| Property       | Type       | Description                                                  |
|-----------------|------------|----------------------------------------------------------------|
| `ready_nodes`  | `Set[int]` | Node ids queued for execution                                 |
| `active_nodes` | `Set[int]` | Node ids currently running (added by `Execute()`, pruned by `Update()` once a node reaches a terminal state) |

### Methods

| Method               | Description                                                                                       |
|-----------------------|-----------------------------------------------------------------------------------------------------|
| `prepare(node)`      | Adds `node.id` to `ready_nodes`, logs it, then calls the abstract `_prepare(node)` hook             |
| `_prepare(node)`     | **Abstract.** Engine-specific per-node preparation — both current engines just set `node.internal.state = NodeState.READY` |
| `__len__()`          | `len(ready_nodes) + len(active_nodes)` — used by `Terminate()` as a single "still have work outstanding" check |

`Bootstrap()` (on both `ManualEngine` and `MonitorEngine`) calls `dag.internal.prepare(node)` for each blocked root node; `NodeInternal.Done()` calls it again for any child that becomes newly unblocked.

---

## `ManualEngine`

`htflow.engines.manual.ManualEngine` executes DAG nodes locally as subprocesses, one batch at a time. Each node is launched one of two ways, chosen once per engine:

- **Through a local `condor_starter`** (when one is usable — see [Launch modes](#launch-modes)) — the node's job ad is built by `condor_submit -dump` and run by a hand-run `condor_starter` with no Schedd or shadow, so the JDL's `output`/`error`/`input`, `environment`, `log` and the rest of the job description are honored.
- **Directly (fallback)** — only the `executable` and (optional) `arguments` fields are read from the submit file and spawned via `subprocess.Popen`; everything else in the JDL is ignored.

### Launch modes

`ManualEngine.__init__()` chooses the mode once, per [`ExecutionConfig.condor_starter`](config.md#executionconfig) (`--condor-starter`/`--no-condor-starter` on the CLI), and logs which it chose at `INFO`:

| `condor_starter` | Mode |
|---|---|
| `None` (default) | Starter mode when a usable starter is found (see below) and HTFlow isn't running as root, otherwise direct launch. This holds even when HTFlow is itself running inside an HTCondor job (e.g. under `submit htcondor --mode manual`), where the nodes run under starters nested inside that job. |
| `True` | Starter mode; raises [`EngineSetupError`](#enginesetuperror) if no usable starter is found, or when running as root |
| `False` | Direct launch, without looking for a starter |

`_find_starter()` considers a starter usable only when all of these hold:

- `condor_submit` is on `PATH`
- HTCondor's `STARTER` setting, read with `htcondor2.param`, names an existing, executable file

A starter running as root (`_running_as_root()`) switches to the job's owner to run the job, and refuses to when that is root too, so every node would fail.

There is no per-node fallback: once the starter mode is chosen, a node whose `condor_submit -dump` or `condor_starter` fails is a failed node. `condor_submit -dump` is killed, failing its node, if it runs longer than `DUMP_TIMEOUT` (60) seconds, or as soon as an interrupt is pending (see [`ManualNode.Execute()`](#manualnode)) — so an interrupt doesn't wait for it.

**Starter configuration.** So that [`Cleanup()`](#cleanup) can shut every starter down cleanly — on all platforms, the same way — `ManualEngine` launches each one with this configuration in its environment (built once per engine by `_starter_env()`), on top of the sandbox/log settings in step 2 below:

| Setting | Why |
|---|---|
| `USE_SHARED_PORT = false` | Binds its own command port, rather than an endpoint only reachable through a running `condor_shared_port` |
| `NETWORK_INTERFACE = 127.0.0.1`, `BIND_ALL_INTERFACES = false` | Listens on loopback only (which also avoids a Windows firewall prompt) |
| `STARTER_ADDRESS_FILE = flowman/nodes/<id>/starter.address` | Where it writes that port's address for HTFlow to read |
| `CONDOR_INHERIT = <htflow's pid>`, `PARENT_CHECK_FIRST_INTERVAL = 1`, `PARENT_CHECK_INTERVAL = 5` | Makes HTFlow the starter's DaemonCore parent, so it shuts itself down once HTFlow is gone (see [Orphaned starters](#orphaned-starters)). Set per launch by `_parent_watch_env()`, replacing any `CONDOR_INHERIT` HTFlow itself inherited |
| `SEC_ADMINISTRATOR_AUTHENTICATION = REQUIRED`, `SEC_ADMINISTRATOR_AUTHENTICATION_METHODS = FS` (`NTSSPI` on Windows) | Administrative commands must prove a local OS identity — the one method that needs no tokens or passwords set up |
| `ALLOW_ADMINISTRATOR = <the installation's own ALLOW_ADMINISTRATOR>, <user>@*` | Whoever already administers HTCondor there (root, `condor`, ...) still can, and so can the user HTFlow runs as: the real account (`_os_user()`), which is who the OS method authenticates it as, whatever `$USER` says. A user name containing whitespace or a comma can't be listed: HTFlow logs a warning, and `Cleanup()` falls back to killing that user's starters. |

`DC_OFF_FAST` requires `ADMINISTRATOR` authorization. HTFlow sends it with `htcondor2.send_command()` from a short-lived child Python process per starter (`_start_off_fast()`), whose environment sets `_CONDOR_SEC_CLIENT_AUTHENTICATION_METHODS` to the same OS method, and makes relative `PYTHONPATH` entries and a relative `CONDOR_CONFIG` absolute, as it runs in the node's directory (`_off_fast_env()`) — so HTFlow's own process configuration is never changed. A child process rather than a thread because `send_command` holds Python's GIL for its whole network exchange: as threads, the commands would go out one at a time, and one stuck on an unresponsive starter would block everything else.

In starter mode, for each node:

1. `condor_submit -dump flowman/nodes/<id>/job.ad <jdl>` runs in the node's working directory (see [`Execute()`](#execute)), which becomes the job's `Iwd` unless the JDL sets `initialdir`. `-dump` never contacts a Schedd. The dump is read back with `classad2.parseNext()` — after stripping the blank line `-dump` writes before each job, which older bindings (e.g. 25.0's) fail to parse — which keeps only the first job the JDL queues (proc 0) — one run per node, the same as direct launch — and fails the node if the JDL queues no jobs at all. `StarterUserLog` is then set to `UserLog` (overriding any value the JDL gave it), since a hand-run starter only writes the job event log named by `StarterUserLog`, and the ad is written back in old ClassAd format. Four more things are adjusted on the way:
   - **Cluster id:** `ClusterId = <id + 1>` and `Cluster = <id + 1>` are passed via `-append`, and the ad's `ClusterId` set to match. `-dump` numbers every JDL's job cluster 1, so nodes naming files by `$(ClusterId)` would otherwise overwrite each other's. It is unique within a run, not across runs or with a real Schedd's clusters.
   - **Environment:** the JDL's `getenv` is extended via `-append` (see **Environment** below).
   - **Executable:** if the job ad's `Cmd` doesn't exist, its file name is looked up on HTFlow's `PATH` (`_executable_on_path()`), so `executable = python3` works as it does in direct launch. `condor_submit` makes a bare name a path in the node's working directory, so the ad can't tell one from an explicit path: an `executable` given as a path to a missing file is looked up the same way, where direct launch would fail. Such a JDL still can't be submitted to a Schedd as it is. Container jobs are left alone.
   - **Universe:** a hand-run starter only runs `vanilla` (including container and Docker jobs), `local` and `java` jobs. `scheduler` jobs are run as `local`, the closest match: both run on the submitting machine, outside any slot. Any other universe (`grid`, `parallel`, `vm`) fails the node, suggesting `--no-condor-starter`. On Windows, a `local` job's ad is also given the `User` the starter looks up, which a Schedd would otherwise record: HTFlow's own account.
2. `condor_starter -job-input-ad job.ad -job-output-ad result.ad -job-cluster <id + 1> -job-proc 0` is launched (node ids count from 0, but no real HTCondor job is in cluster 0) with `_CONDOR_EXECUTE=flowman/execute`, `_CONDOR_LOG=flowman/nodes/<id>`, `_CONDOR_STARTER_LOG=flowman/nodes/<id>/StarterLog`, and `_CONDOR_LOCK`/`_CONDOR_RUN=flowman/nodes/<id>`, so the starter's sandbox (`flowman/execute/dir_<pid>/`, removed when the starter exits), its log, and its private `condor_procd`'s pipe stay out of the HTCondor installation's own directories. The last matters most: `PROCD_ADDRESS` defaults to `$(RUN)/procd_pipe`, and the installation's `LOCK`/`RUN` may not exist without a running `condor_master`, or not be writable by HTFlow's user — in which case the procd can't start and every job fails to run. Each node gets its own, so concurrent starters never share a procd pipe. On Windows the default pipe is named after `LOCK`'s *parent* directory, which all nodes share, so there `_CONDOR_PROCD_ADDRESS` is also set, to a unique `\\.\pipe\htflow_<uuid>`; a second starter using a pipe already in use fails its job. Any `result.ad` left from an earlier run is deleted first, since the starter appends to it. The procd's named pipes, which it leaves behind even on a clean exit, are deleted once the starter exits: were `flowman/` a job's output (`submit htcondor --mode manual --no-shared-fs`), transferring them back could block. On Windows HTFlow also removes the sandbox once the starter exits, unless it was killed: the starter can't, as its `condor_procd`'s working directory is in there.

Things a Schedd/shadow would normally provide still don't happen in starter mode: no file transfer (the job runs directly in its `Iwd`), no `periodic_*`/`on_exit_*` policy, no resource limits from a slot, and no `condor_chirp`/`condor_ssh_to_job`.

**Where the job runs.** Setting `_CONDOR_EXECUTE` only relocates the starter's own sandbox; the job's working directory is still its `Iwd`, the same directory direct launch would use, so the dataflow's input and output files are read and written exactly where they would be otherwise. This holds for container jobs too: with file transfer off, Apptainer bind-mounts the `Iwd` into the container and starts the job there (`--pwd`), and Docker mounts it at the same path and uses it as `--workdir`.

**Environment.** The job's environment differs from direct launch in two ways:

- **What it inherits.** A directly-launched task inherits HTFlow's whole environment (`PATH`, an activated venv/conda environment, ...). In starter mode the job gets its JDL's `environment`, plus these from HTFlow's own: `CONDOR_CONFIG`, `_CONDOR_*`, `PATH`, `PYTHONPATH`, `TZ`, `HOME`, `USER`, `LANG`, `LC_ALL`, `ASAN_OPTIONS` and `LSAN_OPTIONS` ([`SHARED_ENVIRONMENT_GETENV`](config.md#shared_environment_getenv), most of what DAGMan keeps for itself). Bearer tokens (`BEARER_TOKEN`, `BEARER_TOKEN_FILE`) are not carried. The JDL has the last word (`_node_getenv()`):
  - its `environment` beats anything carried;
  - a `getenv` list is added to these, and can exclude any of them (`!PATH`);
  - `getenv = true`, `getenv = false` (carry nothing), and a list of only exclusions are used as they are;
  - container jobs carry nothing unless their JDL asks: HTFlow's `PATH`, `PYTHONPATH`, ... describe the host, and would replace the image's own.
- **Temporary space.** The starter points `$TMPDIR`/`$TMP`/`$TEMP` and `$_CONDOR_SCRATCH_DIR` at its sandbox, which is deleted when the starter exits. A task that leaves something there for a later node to read loses it; files passed between nodes via `transfer_input_files`/`transfer_output_files` are unaffected.

**Container runtime.** A hand-run starter has no machine ad from a startd, so it never sees `HasDocker`: a `container_image = docker://...` job runs under Apptainer (which must be configured via `SINGULARITY`, Linux only) rather than Docker, while `universe = docker`/`docker_image` jobs still go to Docker.

### Orphaned starters

A run that dies without `Cleanup()` — SIGKILLed, its terminal closed (`SIGHUP`), Ctrl+Break on Windows (`SIGBREAK`), or an unexpected error escaping its run loop — leaves its starters behind. Each one shuts itself down, though: HTFlow launches it as though HTFlow were its DaemonCore parent, by putting HTFlow's pid in its `CONDOR_INHERIT` environment variable (`_parent_watch_env()`), and every DaemonCore process watches its parent, shutting down fast once it is gone — killing its job and removing its sandbox, exactly as on [`DC_OFF_FAST`](#cleanup). On POSIX the starter checks every `PARENT_CHECK_INTERVAL` seconds, which HTFlow sets to `PARENT_CHECK_INTERVAL` (5), the first check after 1 second; on Windows it notices at once, holding a handle to HTFlow's process.

`CONDOR_INHERIT` holds HTFlow's pid alone. Its next field would be the parent's command address, which DaemonCore also sends periodic keepalives to: HTFlow has none, and a first keepalive that can't be delivered makes the starter exit at once, without shutting its job down. With no address, every keepalive is simply skipped.

HTCondor releases before 25.14.1 and 26.0.1 ignore `PARENT_CHECK_INTERVAL`: their starters first check after 15 seconds, then only every 120 (`LEGACY_PARENT_CHECK_INTERVAL`). On POSIX, a starter whose HTFlow died and whose pid was reused by another process within one interval won't notice.

A new run can start before an earlier run's starters have noticed, so before launching anything, in either launch mode (holding the lock, so no live run owns them), `ManualEngine` waits for them:

1. Each starter's pid, launch time and host are recorded in `flowman/nodes/<id>/starter.pid` when it is launched, and the file is removed once HTFlow reaps it (in [`Update()`](#update) or [`Cleanup()`](#cleanup)) — so a leftover one names a starter whose run died first. If it can't be written (e.g. a full disk), HTFlow logs a warning and the node runs on as usual.
2. A leftover `starter.pid` that is unreadable, or whose starter is no longer running, is simply removed. A live process that started at another time than the recorded launch, or is another user's, only has the same pid (e.g. after a reboot) and isn't the starter — see [`docs/utils/starters.md`](utils/starters.md). One recorded on another host (`flowman/` is on a shared filesystem) can't be checked on: HTFlow logs a warning and continues, leaving that starter's sandbox alone. If it is in fact still running, its job may run twice at once.
3. Every other one is waited on, all against one deadline `ORPHAN_WAIT_TIMEOUT` (150) seconds away — long enough for an older HTCondor's starter to notice and finish its fast shutdown (`LEGACY_PARENT_CHECK_INTERVAL + STARTER_SHUTDOWN_TIMEOUT`). One still alive then fails engine startup with [`EngineSetupError`](#enginesetuperror) naming its pid, rather than running alongside it.
4. In starter mode, leftover `flowman/execute/dir_<pid>/` sandboxes are then removed — but only those whose starter pid is no longer alive (a starter that was killed outright can't remove its own).

Leftover starters are only ever waited on, never killed or sent anything: telling a reused pid apart by its start time isn't infallible. [`htflow cleanup`](cli.md#htflow-cleanup) refuses to remove `flowman/` while any is still running.

### Constructor

```python
ManualEngine(dag: dag.Dag, config: Optional[ExecutionConfig] = None)
```

The `dag` argument must be a `Dag` produced by `HTCondorDataFlow.generate()`, with each node's `internal` field set to the path of its JDL file. The constructor acquires the working-directory lock, then attaches a `ManualDag` tracker (see [`DagInternal`](#daginternal-abstract-base-class)) to `dag.internal`, chooses the [launch mode](#launch-modes), waits for any [orphaned starters](#orphaned-starters) an earlier run left behind to shut themselves down (then, in starter mode, creates `flowman/execute/` and removes `dir_*` sandboxes left by starters that are no longer running), and wraps every node in a `ManualNode` (passing along `config` and the chosen starter). If any post-lock initialisation raises, the lock is released before the exception propagates.

**Raises** `EngineExecutionError` if the lock cannot be acquired (another engine is running), or `EngineSetupError` if `config.condor_starter` is `True` and no usable starter is found or HTFlow is running as root, or if an [orphaned starter](#orphaned-starters) doesn't shut down in time.

### Exit Codes

| Constant        | Value | Meaning                              |
|-----------------|-------|--------------------------------------|
| `EXIT_SUCCESS`  | `0`   | All nodes completed successfully     |
| `EXIT_FAILURE`  | `1`   | At least one node failed or was orphaned |

### Method Details

#### `Recover()`

Reads `flowman/manual.state` (if it exists) and marks any previously completed nodes as `SUCCESS` before `Bootstrap()` runs. This allows a workflow interrupted mid-run to resume from where it left off rather than re-executing completed nodes.

The state file contains one line per completed node in the format:

```
*** FINISHED <timestamp> <jdl_path>
```

Paths that contain spaces are handled correctly. If a line references a JDL path not found in the current DAG, `Recover()` raises `RuntimeError`.

#### `Bootstrap()`

Transitions all root nodes (nodes with no parents, and not already marked `SUCCESS` by `Recover()`) from `BLOCKED` to `READY` and enqueues them for execution.

#### `Execute()`

Launches a subprocess for every node currently in the `READY` state, up to `config.max_active_nodes` simultaneously-`ACTIVE` nodes — once that many are active, the rest of `ready_nodes` is left alone until a future `Execute()` call (after `Update()` has freed up capacity). It also stops launching, leaving the rest of `ready_nodes` alone, as soon as [`interrupt_pending`](#constructor) is set. `-1` disables the cap entirely; `0` launches nothing. See [`docs/config.md`](config.md#executionconfig). Each task is launched as described in [Launch modes](#launch-modes). Directory behavior depends only on `config.relative_to_source` — `config.resolve_from` never changes a task's working directory:

- **`relative_to_source=False` (default, including when `resolve_from` is set)** — no directory change occurs; the task inherits HTFlow's own current working directory (in starter mode, `condor_submit -dump` runs there, making it the job's `Iwd`), so relative paths in the submit file resolve against wherever HTFlow was invoked from, not against the JDL's own directory. If `resolve_from` was set, any relative `transfer_input_files`/`transfer_output_files` entries were already rewritten to absolute paths during `__resolve()` (see [`docs/dataflow.md`](dataflow.md#job-type-shapes) / [`docs/config.md`](config.md)), so this JDL is whatever `HTCondorDataFlow.generate()` produced — the original file, or a `.resolved` copy.
- **`relative_to_source=True`** — the task is run with the JDL's own parent directory as its working directory (via `ChangeDir` when launched directly; as the job's `Iwd` in starter mode), matching the JDL-colocated behavior.

In either mode, a JDL's `initialdir` is resolved relative to that directory — though only starter mode honors it at all.

If a node's process fails to start (including, in starter mode, `condor_submit -dump` failing), it is immediately transitioned to `FAILURE` and its children are `ORPHAN`ed.

The rest of this section applies to direct launch only. `arguments` is optional — a JDL that declares none is launched as the bare `executable`, with no argv tail. When present it is tokenized via `shlex.split(args, posix=(os.name != "nt"))` — POSIX mode (which treats `\` as an escape character) everywhere except Windows, where it would otherwise mangle a literal backslash in a Windows-style path. On Windows, `executable` is also launched directly via `subprocess.Popen(cmd, shell=False)` exactly as on POSIX, which means a JDL like `executable = foo.sh` won't run — Windows has no shebang-line/executable-bit interpretation. See [Platform Support](../README.md#platform-support).

#### `Update()`

Polls all `ACTIVE` nodes. For each process that has exited, `ManualNode.CheckExit()` decides whether the node succeeded:
- Success → `Done()`: node transitions to `SUCCESS`, its completion is appended to `flowman/manual.state`, and children that are now unblocked move to `READY`
- Failure → `Fail()` with the reason `CheckExit()` returned: node transitions to `FAILURE`, children are `ORPHAN`ed

When launched directly, success is exit code `0`. In starter mode, the starter's exit code only says whether the starter itself worked, so success needs both:
- the starter exited `0` — anything else fails the node with `condor_starter exited with code <N>` and points at its `StarterLog`
- its `result.ad` (read with `classad2.parseOne()`, which merges every ad the starter appended, later attributes winning) reports `ExitBySignal = false` and `ExitCode = 0` — a non-zero exit fails it with `Exited with code <N>`, a signal with `Died on signal <N>`, a missing `result.ad` (the job never ran) with `condor_starter reported no job result`, and an unreadable or unparsable one with `could not read`/`could not parse condor_starter's job result` — never by raising out of `Update()`

#### `Terminate() → Optional[int]`

Returns `None` while any nodes are still `READY` or `ACTIVE`. Once all nodes have reached a terminal state, releases the lock and returns:
- `0` (`EXIT_SUCCESS`) — every node succeeded
- `1` (`EXIT_FAILURE`) — at least one node failed or was orphaned

#### `Cleanup()`

Stops and waits on any still-running subprocesses, then logs the failed-nodes summary and releases the lock — the same as normal termination, including when no nodes are active (there is then simply nothing to stop). Called by `htflow execute` on interruption (`SIGINT`/`SIGTERM`), at most once — not during normal termination. A run that ends any other way leaves its starters to [shut themselves down](#orphaned-starters).

A directly-launched task is killed. In starter mode, on every platform, the starter is sent DaemonCore's `DC_OFF_FAST` command — its fast shutdown — over its own loopback command port (see [Starter configuration](#launch-modes)), so it kills its job and removes its sandbox itself:

1. `Stop()` reads the starter's address from `flowman/nodes/<id>/starter.address`, waiting for a just-launched starter to write it, then starts the child process sending it the command — without waiting for it, so many starters' commands are in flight at once: up to `MAX_CONCURRENT_SHUTDOWNS` (32), each child being a Python process. Once that many are in flight, the oldest is finished (step 3) before the next node is stopped.
2. If no address appears, or the child can't be started, the starter is killed instead, with a warning — which leaves its job running and its sandbox behind.
3. `FinishShutdown()` then checks the child, which has `STARTER_SHUTDOWN_TIMEOUT` (30) seconds from its own start: if sending failed (e.g. it couldn't connect or wasn't authorized — logged with the last line of the child's `off_fast.log`) the starter is killed; if it is still going at its deadline, both it and the starter are killed.
4. `Wait()` waits for each starter that wasn't killed to exit, and kills it if it hasn't by the deadline.

Once a starter has exited and been reaped, its `starter.pid` is removed (see [Orphaned starters](#orphaned-starters)).

A node whose `Stop()`, `FinishShutdown()` or `Wait()` raises is logged and skipped rather than ending the cleanup; the failed-nodes summary and lock release always happen, and only once even if `Terminate()` already did them (e.g. an interrupt landing just as the run finishes). Every node is stopped, and every command sent, before any is waited on. All nodes share one deadline for addresses to appear — `STARTER_ADDRESS_TIMEOUT` (5) seconds from the start of `Cleanup()` — and one for the starters to exit — `STARTER_SHUTDOWN_TIMEOUT` seconds from when the last command was sent — so cleaning up up to `MAX_CONCURRENT_SHUTDOWNS` nodes takes no longer than cleaning up one. Beyond that, a starter whose command hangs holds up the next send by up to its own deadline.

Each starter — and each child sending one its command — is also launched out of reach of the terminal's own interrupts (`_isolated()`): in a process group of its own (`preexec_fn=os.setpgrp`; Popen's `process_group` needs Python 3.11), but still in HTFlow's session, on POSIX, and in a new process group without a console window (`CREATE_NEW_PROCESS_GROUP | CREATE_NO_WINDOW`) on Windows. Its stdin is `/dev/null` (`NUL`), never the terminal, so it can't be stopped for reading from it as a background process group would be. A terminal's Ctrl+C (and Ctrl+Break) reaches every process in its foreground process group or console, and the starter handles neither — DaemonCore installs no `SIGINT` handler, and on Windows the starter restores the default console handling — so a starter sharing HTFlow's would die on it at once, leaving its job running and its sandbox behind, rather than be shut down by `Cleanup()`; and a second Ctrl+C during cleanup would kill the children mid-send.

### Usage

```python
from htflow.dataflow import HTCondorDataFlow
from htflow.engines.manual import ManualEngine

dag = HTCondorDataFlow(files=["a.sub", "b.sub", "c.sub"]).generate()
engine = ManualEngine(dag)

engine.Recover()
engine.Bootstrap()
while (code := engine.Terminate()) is None:
    engine.Execute()
    engine.Update()

exit(code)
```

---

## `ManualNode`

`htflow.engines.manual.ManualNode` subclasses [`NodeInternal`](#nodeinternal-abstract-base-class), adding subprocess tracking for use by `ManualEngine`. Nodes are not created directly — `ManualEngine.__init__()` creates one per DAG node. All state-machine behavior (states, transitions, `Notify`/`Done`/`Fail`/`Orphaned`) is inherited unchanged from `NodeInternal`; `Recover()` can also transition `BLOCKED` or `READY` nodes directly to `SUCCESS` when restoring a prior run's state.

### Constructor

```python
ManualNode(node: dag.Node, config: Optional[ExecutionConfig] = None,
           starter: Optional[Path] = None, workdir: Optional[Path] = None,
           starter_env: Optional[dict] = None)
```

`starter` is the `condor_starter` to launch the node through, or `None` to launch its executable directly (see [Launch modes](#launch-modes)). `workdir` is the engine's absolute working directory, required alongside `starter`. `starter_env` is the extra environment for the starter — the [starter configuration](#launch-modes) from `_starter_env()`.

### Properties

| Property  | Type                          | Description                                              |
|-----------|-------------------------------|-----------------------------------------------------------|
| `process` | `Optional[subprocess.Popen]`  | The node's spawned subprocess (the `condor_starter` itself in starter mode), once `Execute()` has run |
| `shutdown_in_flight` | `bool` | Whether `Stop()` started sending `DC_OFF_FAST` that `FinishShutdown()` hasn't yet checked on |

### Methods

| Method                        | Description |
|-------------------------------|-------------|
| `Execute(abort=None)`         | Launches the node — directly, from its JDL's `executable`/`arguments`, or through the starter (see [Launch modes](#launch-modes)) — and transitions to `NodeState.ACTIVE`. `abort`, a callable, is polled while `condor_submit -dump` runs: once it returns true, `condor_submit` is killed and the launch fails. `ManualEngine.Execute()` passes one returning [`interrupt_pending`](#constructor). `Done()` does not itself write the state file; the caller (`ManualEngine.Update()`) appends the completion line after invoking `Done()`. |
| `CheckExit()` → `Optional[str]` | Once `process` has exited, returns why the node failed, or `None` if it succeeded (see [`Update()`](#update)) |
| `Stop(address_deadline=None)` | Starts terminating `process` without waiting for it: for a starter, starts a child process sending it `DC_OFF_FAST` (killing the starter instead if it hasn't written its address by `address_deadline`, a `time()` — default `STARTER_ADDRESS_TIMEOUT` seconds from now — or the child can't be started); otherwise kill — see [`Cleanup()`](#cleanup) |
| `FinishShutdown()`            | Waits for the `DC_OFF_FAST` that `Stop()` started sending, if any, until `STARTER_SHUTDOWN_TIMEOUT` seconds after it started; kills the starter (and a hung sender) if sending failed or didn't finish in time |
| `Wait(deadline=None)`         | Waits for a stopped `process` to exit, calling `FinishShutdown()` first. A starter that wasn't killed is killed if it is still going at `deadline` (a `time()`; default `STARTER_SHUTDOWN_TIMEOUT` seconds from now). Calls `Reaped()` once `process` has exited |
| `Reaped()`                    | Forgets the exited starter's pid, removing its `starter.pid` (see [Orphaned starters](#orphaned-starters)), its `condor_procd`'s leftover named pipes and, on Windows, its sandbox (unless it was killed); does nothing for a directly-launched node. Also called by `ManualEngine.Update()` |

---

## `ManualDag`

`htflow.engines.manual.ManualDag` subclasses [`DagInternal`](#daginternal-abstract-base-class), attached to `dag.internal` by `ManualEngine`. It adds nothing beyond the base class — `_prepare(node)` just sets `node.internal.state = NodeState.READY`; `ready_nodes`/`active_nodes` are inherited unchanged.

---

## `MonitorEngine`

`htflow.engines.monitor.MonitorEngine` executes DAG nodes by submitting their JDLs to a live, local `htcondor2.Schedd()` and watching a shared HTCondor job event log for `SUBMIT`/`JOB_TERMINATED`/`JOB_ABORTED`/`CLUSTER_REMOVE` events, rather than running anything as a local subprocess. It requires a reachable HTCondor Schedd — see `tests/test_monitor.py` for the gating pattern used to skip (or, with `HTFLOW_REQUIRE_CONDOR=1`, fail) when one isn't available.

### Constructor

```python
MonitorEngine(dag: dag.Dag, config: Optional[ExecutionConfig] = None)
```

Same contract as `ManualEngine`: acquires the working-directory lock, attaches a `MonitorDag` tracker to `dag.internal`, wraps every node in a `MonitorNode`, and releases the lock if anything in the `try` block raises. In addition it:

- Creates (`touch`s) and opens `flowman/dataflow.shared.log` as an `htcondor2.JobEventLog` — this is the one file every submitted job's events get written into, regardless of what `log` (if any) each JDL sets for itself (see [Job submission](#job-submission) below). `htcondor2.JobEventLog` requires the file to already exist; nothing else creates it.
- Picks a default HTCondor batch name, `"flowman+" + hash_name(cwd)` (see [`docs/utils/naming.md`](utils/naming.md)) — content-addressed on the current working directory, so re-running from the same directory reuses the same batch name.
- If running itself as an HTCondor job (`_CONDOR_JOB_AD` env var set — e.g. launched by DAGMan, or by `htflow submit htcondor --mode monitor`, see [`docs/cli.md`](cli.md#htflow-submit-htcondor---mode-manualmonitor)), reads its own job ad and switches to `batch_name = f"flowman-monitor+{ClusterId}"`, and tags every job it submits with `My.ManagerId = <that ClusterId>` (stringified -- `htcondor2.Submit` rejects a raw `int` value) — this is what lets `Cleanup()` target exactly this run's jobs via a `ManagerId` constraint instead of scanning `active_nodes`.

**Raises** `EngineExecutionError` if the lock cannot be acquired (another engine is running).

### Exit Codes

Same as `ManualEngine`: `EXIT_SUCCESS = 0`, `EXIT_FAILURE = 1`.

### Job submission

`MonitorNode.Execute(schedd, **kwargs)` reads the node's JDL, then sets, on top of whatever the JDL itself already specifies:

| Submit key                       | Value                                  | Purpose                                                                 |
|-----------------------------------|-----------------------------------------|---------------------------------------------------------------------------|
| `node_name` (macro) / `My.NodeName` | the node's content-addressed name      | Lets `__process_log_events` map a `SUBMIT`/`CLUSTER_SUBMIT` event back to the node that submitted it |
| `submit_event_notes_attrs`       | `NodeName`                              | Tells the schedd to include `NodeName` in the submit event's `StructuredNotes` — only `DAGNodeName`/`JobBatchName` are included by default |
| `dagman_log`                      | `flowman/dataflow.shared.log`           | HTCondor's own `SUBMIT_KEY_DagmanLogFile` mechanism (the same one DAGMan itself uses) — every submitted job *additionally* writes its events here, on top of whatever `log` the JDL itself sets. This is what lets one `JobEventLog` watch every node regardless of per-JDL logging. |
| `My.ManagerId`                    | this run's own `ClusterId` (if any)     | Only set when `MonitorEngine` is itself running as a DAGMan-launched job — see [Constructor](#constructor-2) above |

After submission, `schedd.reschedule()` is called once per `Execute()` batch (not per node) — `schedd.submit()` does not itself kick the schedd the way the `condor_submit` CLI does, so without this, newly-submitted jobs would sit unprocessed until the schedd's own periodic scheduling cycle (`SCHEDD_INTERVAL`, defaults to 300s) comes around on its own.

### Method Details

#### `Recover()`

Replays every event already in `flowman/dataflow.shared.log` through the same handling `Update()` uses (see [Event processing](#event-processing)), with log messages prefixed `[RECOVERY]`. Unlike `ManualEngine.Recover()` (a custom state-file format), this reuses the real HTCondor event log directly — a job's handle is set from the event itself (`event.cluster`) rather than from a previously-submitted `htcondor2.SubmitResult`.

#### `Bootstrap()`

Same as `ManualEngine.Bootstrap()`: transitions blocked root nodes to `READY` via `dag.internal.prepare()`.

#### `Execute()`

Submits nodes from `ready_nodes`, moving each to `active_nodes` on success — capped at `config.max_active_nodes` simultaneously-`ACTIVE` nodes, exactly like `ManualEngine.Execute()` (see [`docs/config.md`](config.md#executionconfig)); any nodes left over once the cap is hit are submitted on a future `Execute()` call instead. It also stops submitting as soon as [`interrupt_pending`](#constructor) is set (a submission already in progress still finishes first). A submission failure (raised exception, not a subsequent job-level failure) immediately fails that node and orphans its children, matching `ManualEngine`. See [Job submission](#job-submission) above for what happens per node, and the `reschedule()` note for why it's called once per batch.

#### `Update()`

Reads any new events from the shared job event log and updates node/job state accordingly (see [Event processing](#event-processing)).

#### `Terminate() → Optional[int]`

Same contract as `ManualEngine.Terminate()`: `None` while `ready_nodes`/`active_nodes` are non-empty or any node is non-terminal; otherwise releases the lock and returns `EXIT_SUCCESS`/`EXIT_FAILURE`.

#### `Cleanup()`

Removes this run's jobs from the schedd (`htcondor2.JobAction.Remove`), then releases the lock. The removal constraint is `ManagerId == <ClusterId>` when running as a DAGMan-launched job, or otherwise `member(ClusterId, {...})` built from the cluster ids of every node currently in `active_nodes`. Called only from signal handlers on interruption, like `ManualEngine.Cleanup()`.

### Event processing

`__process_log_events()` (used by both `Recover()` and `Update()`) handles:

| Event                          | Effect                                                                                          |
|----------------------------------|----------------------------------------------------------------------------------------------------|
| `SUBMIT` / `CLUSTER_SUBMIT`     | Maps the event back to its node via `StructuredNotes["NodeName"]`, records the cluster id ↔ node id mapping, marks the node a `factory` node on `CLUSTER_SUBMIT` (late materialization — the event describes the whole cluster, not one proc, and carries `proc == -1`), otherwise increments the node's queued-job count and seeds that proc's exit state as unknown |
| `JOB_TERMINATED`                | Records the proc's exit code (or `-1 * signal number` if it terminated abnormally), decrements the queued count, and checks whether the node is now fully done |
| `JOB_ABORTED`                    | Same as `JOB_TERMINATED`, but records a sentinel `JOB_EXIT_ABORTED` exit code                     |
| `CLUSTER_REMOVE`                 | Only meaningful for factory nodes — signals that late materialization is completely finished; the node's completion check runs even though its per-proc queued count may not have naturally reached zero on its own |

A node is considered done once its queued-job count reaches zero (and, for factory nodes, only once `CLUSTER_REMOVE` has been seen): all-zero exit codes call `Done()`; any nonzero exit code calls `Fail()` with a summary of how many of the node's jobs didn't exit cleanly. Either way, the node id is dropped from `active_nodes`.

**Known limitation:** a job going on hold (`JOB_HELD`) is not one of the handled event types — a held job leaves its node stuck non-terminal indefinitely, since nothing decrements its queued count or marks it done/failed. This is deliberate: the engine itself doesn't assume a held job should be treated as failed or auto-removed (a real workflow's held job should stay held for inspection). `tests/test_monitor.py` works around this for its own safety by adding `periodic_remove = JobStatus == 5` to its test JDLs only — not something `MonitorEngine` does for real submissions.

### Usage

```python
from htflow.dataflow import HTCondorDataFlow
from htflow.engines.monitor import MonitorEngine

dag = HTCondorDataFlow(files=["a.sub", "b.sub", "c.sub"]).generate()
engine = MonitorEngine(dag)

engine.Recover()
engine.Bootstrap()
while (code := engine.Terminate()) is None:
    engine.Execute()
    engine.Update()

exit(code)
```

---

## `MonitorNode`

`htflow.engines.monitor.MonitorNode` subclasses [`NodeInternal`](#nodeinternal-abstract-base-class), adding HTCondor submission-handle and per-proc job-state tracking for use by `MonitorEngine`. Nodes are not created directly — `MonitorEngine.__init__()` creates one per DAG node.

### Properties

| Property   | Type                                     | Description                                                                 |
|-------------|--------------------------------------------|---------------------------------------------------------------------------|
| `handle`   | `Union[int, htcondor2.SubmitResult]`      | The `SubmitResult` from this node's own `Execute()`, or a bare cluster id when set during `Recover()` |
| `factory`  | `bool`                                     | Whether this node materializes more than one job (seen a `CLUSTER_SUBMIT` event) — gates the `CLUSTER_REMOVE`-only completion check |
| `jobs`     | `List[int]`                                | Per-proc exit codes, indexed by HTCondor proc id (`JOB_EXIT_UNKNOWN`/`JOB_EXIT_ABORTED` sentinels for unresolved/aborted procs) |
| `queued`   | `int`                                       | Count of this node's procs that have submitted but not yet exited          |
| `jobid`    | `Optional[int]`                            | This node's HTCondor cluster id, or `None` before submission                |

Also supports `node.internal[proc]`/`node.internal[proc] = exit_code` (`__getitem__`/`__setitem__`) for per-proc exit-code lookup/assignment, `len(node.internal)` for the number of tracked procs, and `job_queued()`/`job_exited()` to adjust `queued`.

### `Execute(schedd, **kwargs)`

Reads the JDL, tags and submits it as described in [Job submission](#job-submission) above, and transitions to `NodeState.ACTIVE`.

---

## `MonitorDag`

`htflow.engines.monitor.MonitorDag` subclasses [`DagInternal`](#daginternal-abstract-base-class), attached to `dag.internal` by `MonitorEngine`. On top of the inherited `ready_nodes`/`active_nodes`, it maintains a HTCondor cluster id ↔ node id mapping (`node_jid_map`), exposed through the same `__getitem__`/`__contains__`/`__setitem__` interface used elsewhere in `htflow`:

| Access                      | Behavior                                                                 |
|-------------------------------|-----------------------------------------------------------------------|
| `dag.internal[node_name: str]` | Looks the name up in the underlying `dag.Dag` and returns its node id (`KeyError` if not found) |
| `dag.internal[cluster_id: int]` | Returns the node id previously recorded for that HTCondor cluster id |
| `dag.internal[cluster_id] = node_id` | Records a new cluster id → node id mapping (set once, on the first `SUBMIT`/`CLUSTER_SUBMIT` event for that cluster) |
| `cluster_id in dag.internal` / `node_name in dag.internal` | Existence check for either key type                        |
