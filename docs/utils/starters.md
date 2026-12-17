# `htflow.utils.starters` — leftover `condor_starter`s

Tells whether `condor_starter`s launched by an earlier `execute manual` are still running, from the `flowman/nodes/<id>/starter.pid` files that run left behind. Used by `ManualEngine`, which waits for them (see [Orphaned starters](../engines.md#orphaned-starters)), and by `htflow cleanup`, which refuses to remove `flowman/` under them. It imports no HTCondor bindings, so `cleanup` works without them.

| Function | Description |
|---|---|
| `write_pid_file(pid_file, pid)` | Records a just-launched starter as `<pid> <launch time> <hostname>` |
| `live_starter(pid_file) → Optional[int]` | The starter's pid if it is still running on this host, else `None` (also when the file is missing or unreadable) |
| `live_starters(nodes_dir) → List[Tuple[Path, int]]` | Every `(pid_file, pid)` under `nodes_dir` whose starter is still running on this host |
| `foreign_starter(pid_file) → Optional[Tuple[int, str]]` | `(pid, host)` if the file was written on another host, else `None` |
| `foreign_starters(nodes_dir) → List[Tuple[Path, int, str]]` | Every `(pid_file, pid, host)` under `nodes_dir` from another host |
| `pid_alive(pid) → bool` | Whether any process with this pid is running, whatever it is. One that has exited but was never reaped (a zombie — an orphan stays one in a container whose PID 1 is no real init) is not |

## Reused pids

Once a starter has exited, its pid can be given to an unrelated process — almost certainly so after a reboot. A process that started more than `START_TIME_SLACK` (60) seconds before or after the recorded launch is therefore not the starter. The start time comes from:

| Platform | Source |
|---|---|
| Linux | `/proc/<pid>/stat` (not `ps`, which minimal containers lack) |
| macOS and other POSIX | `ps -o etime=` |
| Windows | `GetProcessTimes()` |

When the start time can't be told, the process is assumed to be the starter: waiting needlessly is safer than running a job twice. The exception is another user's process (on Windows, one HTFlow isn't allowed to query), which isn't the starter. A system clock changed by more than the slack while a starter runs makes it look like a reused pid.

## Other hosts

A pid means nothing on another host, and `flowman/` may be on a shared filesystem. A file recorded on another host is therefore never reported by `live_starter()`, only by `foreign_starter()`; `ManualEngine` and `htflow cleanup` log a warning for it and continue.
