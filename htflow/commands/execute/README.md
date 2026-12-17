# `htflow execute <engine>`

Runs the dataflow directly in the current process, using one of two engines. (To run it as a *submitted* HTCondor job instead, see [`../submit/README.md`](../submit/README.md).)

```
htflow execute manual --jdl a.sub b.sub [--interval SECONDS] [--max-active-nodes N] [--condor-starter | --no-condor-starter]
htflow execute monitor --dir ./jobs/ [--interval SECONDS] [--max-active-nodes N]
```

| Argument | Description |
|---|---|
| `engine` (positional, required) | `manual` — run each ready node locally, through a `condor_starter` when a usable one is found. `monitor` — submit each ready node to a local HTCondor Schedd and watch it. |
| `--interval SECONDS` | Polling interval between `Execute()`/`Update()` cycles (default: `1.0`) |
| `--max-active-nodes N` | Cap on simultaneously-`ACTIVE` nodes, enforced identically by both engines (default: `100`). `-1` = unlimited, `0` = execute no nodes, `N` = cap at `N`; anything else exits **2**. |
| `--condor-starter`, `--no-condor-starter` | `manual` only (exits **125** with another engine). Require, or never use, a local `condor_starter`. |

Also accepts every `common_parser` flag — `--jdl`/`--dir`, `--job-shapes`, `--relative-to-source`/`--resolve-from`, `--node-name-length`; see [`docs/cli.md`](../../../docs/cli.md) for the full reference.

## Behavior

`_load_engine(name)` dynamically imports `htflow.engines.<name>` and picks the first concrete `Engine` subclass it finds. Adding a third engine means dropping a new module under `engines/` *and* adding its name to this file's `choices` list — unlike `commands/` itself, engine names aren't auto-discovered. See [`docs/commands.md`](../../../docs/commands.md).

The run loop: acquire `flowman/flowman.lock` (exits **75** if another engine already holds it) → `engine.Recover()` → `engine.Bootstrap()` → repeat `Execute()` / `Update()` / `sleep(--interval)` until `Terminate()` returns an exit code. `SIGINT`/`SIGTERM` release the lock via the engine's own `Cleanup()` first. See [`docs/engines.md`](../../../docs/engines.md) for what `ManualEngine`/`MonitorEngine` actually do.

## Exit codes

| Code | Meaning |
|---|---|
| `0` | every node succeeded |
| `1` | at least one node failed, or the run was interrupted |
| `75` (`EXIT_ENGINE_ACTIVE`) | another engine already holds `flowman/flowman.lock` |
| `125` (`EXIT_SETUP_FAILURE`) | the requested engine name failed to load; `--[no-]condor-starter` given with another engine than `manual`; `--condor-starter` with no usable starter, or as root; or a starter an earlier run left running didn't shut down in time |
