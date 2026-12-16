# Copyright 2026 Center for High Throughput Computing (CHTC)
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

from .engine import Engine, EngineSetupError
from ._internal import NodeState, NodeInternal, DagInternal
from ..config import ExecutionConfig, SHARED_ENVIRONMENT_GETENV
from ..utils.directory import ChangeDir
from ..utils.starters import foreign_starter, live_starter, pid_alive, write_pid_file
from .. import dag
from typing import Callable, Optional
from pathlib import Path
from collections import deque
from time import time as now, sleep
import os
import re
import sys
import shutil
import subprocess
import shlex
import logging
import uuid
import classad2
import htcondor2

logger = logging.getLogger(__name__)

# How long Cleanup() gives a condor_starter to kill its job and remove its
# sandbox after being told to shut down before killing the starter outright.
STARTER_SHUTDOWN_TIMEOUT = 30

# How long Stop() waits for a just-launched condor_starter to write its
# command address before giving up on shutting it down cleanly.
STARTER_ADDRESS_TIMEOUT = 5

# Windows: how long to keep trying to remove an exited starter's sandbox,
# while its condor_procd finishes exiting too (see _remove_sandbox).
SANDBOX_REMOVE_TIMEOUT = 2

# How long a node's `condor_submit -dump` may take before the node fails.
DUMP_TIMEOUT = 60

# How many DC_OFF_FAST senders (one child Python process each, see
# _start_off_fast) Cleanup() runs at once.
MAX_CONCURRENT_SHUTDOWNS = 32

# How often (in seconds) each condor_starter checks that htflow is still
# alive, shutting itself down fast once it isn't (see _parent_watch_env).
# On POSIX that is DaemonCore's PARENT_CHECK_INTERVAL; on Windows the
# starter notices htflow exiting at once instead.
PARENT_CHECK_INTERVAL = 5

# The fixed parent-check interval of HTCondor releases before 25.14.1 and
# 26.0.1, which ignore PARENT_CHECK_INTERVAL
LEGACY_PARENT_CHECK_INTERVAL = 120

_ON_WINDOWS = os.name == "nt"

# JobUniverse values (condor_universe.h)
_VANILLA, _SCHEDULER, _JAVA, _LOCAL = 5, 7, 10, 12

# How long ManualEngine's constructor waits for condor_starters an earlier
# run left running to notice it is gone and shut themselves down: long
# enough for a starter of an older HTCondor to notice too.
ORPHAN_WAIT_TIMEOUT = max(PARENT_CHECK_INTERVAL, LEGACY_PARENT_CHECK_INTERVAL) + STARTER_SHUTDOWN_TIMEOUT

# The authentication method proving a local OS identity on this platform --
# the only way the starters HTFlow launches accept administrative commands.
_OS_AUTH_METHOD = "NTSSPI" if os.name == "nt" else "FS"


def _split_arguments(args: str, *, windows: bool = (os.name == "nt")) -> list:
    """Tokenize a JDL `arguments` value the way it should be launched on this
    platform. shlex.split()'s default posix=True treats backslash as an
    escape character -- correct on POSIX, wrong for a Windows-style path or
    argument, which should pass through unmangled (posix=False)."""
    return shlex.split(args, posix=not windows)


def _unquote_v2(value: str) -> Optional[str]:
    """Return the inner string of a V2-syntax (double-quoted) `arguments`/
    `environment` value with its doubled quotes collapsed, or None if value
    uses the V1 (unquoted) syntax."""
    if len(value) >= 2 and value.startswith('"') and value.endswith('"'):
        return value[1:-1].replace('""', '"')
    return None


def _config_val(name: str) -> Optional[str]:
    """Return an HTCondor configuration value, or None if it is undefined"""
    value = htcondor2.param.get(name)
    return None if value is None else str(value)


def _running_as_root() -> bool:
    """Whether a condor_starter launched now would run as root (never on
    Windows). One that does switches to the job's owner to run the job, and
    refuses to when that is root too -- as it is for a job root launches."""
    return os.name != "nt" and os.getuid() == 0


def _os_user() -> Optional[str]:
    """The account this process really runs as, which is who _OS_AUTH_METHOD
    proves it to be -- unlike getpass.getuser(), which believes $LOGNAME and
    $USER. None if it has no name."""
    try:
        if os.name == "nt":
            return os.getlogin()
        import pwd
        return pwd.getpwuid(os.geteuid()).pw_name
    except (KeyError, OSError):
        return None


def _find_starter() -> Optional[Path]:
    """Return the local HTCondor installation's condor_starter (its STARTER
    config value) if nodes can be launched through it, else None. Also
    requires condor_submit, which builds each node's job ad."""
    if shutil.which("condor_submit") is None:
        return None

    value = _config_val("STARTER")
    if value is None:
        return None

    starter = Path(value)
    if not starter.is_file() or not os.access(starter, os.X_OK):
        return None

    return starter


def _starter_env() -> dict:
    """Configuration (as _CONDOR_* environment variables) for every
    condor_starter HTFlow launches, so it accepts DC_OFF_FAST -- the clean
    shutdown Cleanup() sends -- from HTFlow's own user over its own loopback
    command port, as well as from the installation's existing administrators."""
    env = {
        # Its own command port, rather than an endpoint only reachable
        # through a running condor_shared_port
        "_CONDOR_USE_SHARED_PORT": "false",
        # ...listening on loopback only
        "_CONDOR_NETWORK_INTERFACE": "127.0.0.1",
        "_CONDOR_BIND_ALL_INTERFACES": "false",
        # Administrative commands must prove a local OS identity
        "_CONDOR_SEC_ADMINISTRATOR_AUTHENTICATION": "REQUIRED",
        "_CONDOR_SEC_ADMINISTRATOR_AUTHENTICATION_METHODS": _OS_AUTH_METHOD,
    }

    admins = []
    existing = _config_val("ALLOW_ADMINISTRATOR")
    if existing is not None:
        admins.append(existing)

    user = _os_user()

    # Authorization lists are comma/whitespace separated, with no quoting
    if user and not re.search(r"[\s,]", user):
        admins.append(f"{user}@*")
    else:
        logger.warning("Cannot authorize user %r to shut down the condor_starters it launches: "
                       "Cleanup() will have to kill them, leaving their jobs and sandboxes behind", user)

    if admins:
        env["_CONDOR_ALLOW_ADMINISTRATOR"] = ", ".join(admins)

    return env


def _isolated() -> dict:
    """subprocess.Popen arguments keeping a child out of reach of the
    terminal's own interrupts. A terminal's Ctrl+C (and on Windows,
    Ctrl+Break) reaches every process in its foreground process group or
    console: a condor_starter handles neither, so one sharing htflow's would
    die without killing its job or removing its sandbox, and a process
    sending one its shutdown command would die before sending it. Kept out
    of reach, only Cleanup() stops them -- or, should htflow die without
    it, the starter itself (see _parent_watch_env).

    On POSIX that is a process group of its own, but still in htflow's
    session; its stdin is never the terminal (see _launch_starter and
    _start_off_fast), so it can't be stopped for reading from it as a
    background process group would be. (setpgrp rather than Popen's
    process_group, which needs Python 3.11.)"""
    if os.name == "nt":
        return {"creationflags": subprocess.CREATE_NEW_PROCESS_GROUP | subprocess.CREATE_NO_WINDOW}
    return {"preexec_fn": os.setpgrp}


def _parent_watch_env() -> dict:
    """Environment telling a condor_starter that htflow is its parent, so
    it shuts itself down fast -- killing its job and removing its sandbox,
    as on DC_OFF_FAST -- once htflow is gone, however htflow died. DaemonCore
    watches the parent pid it finds in CONDOR_INHERIT: on POSIX polling it
    every PARENT_CHECK_INTERVAL seconds, on Windows noticing its exit at once.

    CONDOR_INHERIT holds only the pid. Its next field would be the parent's
    command address, which DaemonCore also sends periodic keepalives to;
    htflow has none, and a first keepalive that can't be delivered makes
    DaemonCore exit at once (without shutting its job down). With no
    address, every keepalive is simply skipped."""
    return {
        "CONDOR_INHERIT": str(os.getpid()),
        "_CONDOR_PARENT_CHECK_FIRST_INTERVAL": "1",
        "_CONDOR_PARENT_CHECK_INTERVAL": str(PARENT_CHECK_INTERVAL),
    }


# Run by _start_off_fast() in a child Python process: sends DC_OFF_FAST to the
# DaemonCore process whose address (a sinful string) is its argument
_OFF_FAST_SCRIPT = (
    "import sys, classad2, htcondor2\n"
    "htcondor2.send_command(classad2.ClassAd({'MyType': 'Generic', 'MyAddress': sys.argv[1]}),\n"
    "                       htcondor2.DaemonCommand.OffFast)\n"
)


def _read_address(address_file: Path) -> Optional[str]:
    """The command address in a starter's STARTER_ADDRESS_FILE, or None if
    it isn't there (yet) or can't be read"""
    try:
        # DaemonCore writes the file whole (via rename); its first line is
        # the address, the rest version information
        lines = address_file.read_text().splitlines()
    except OSError:
        # Missing -- or, on Windows, caught mid-rename (PermissionError)
        return None
    return lines[0].strip() if lines and lines[0].strip() else None


def _remove(path: Path) -> None:
    """Remove a file if it exists. A failure is only logged: on Windows a
    just-killed process can still hold it open for a moment."""
    try:
        path.unlink(missing_ok=True)
    except OSError as e:
        logger.debug("Could not remove %s: %s", path, e)


def _remove_procd_pipes(node_dir: Path) -> None:
    """Remove the named pipes a starter's condor_procd leaves behind even on a
    clean exit (POSIX only: on Windows they aren't files). Were flowman/ the
    output of a job, transferring it could block opening them."""
    for pipe in node_dir.glob("procd_pipe*"):
        _remove(pipe)


def _remove_sandbox(sandbox: Path) -> None:
    """Windows: remove the sandbox a cleanly exited starter left behind. The
    starter can't: the condor_procd it runs has its working directory in
    there, which Windows won't delete, and may outlive it by a moment. One
    still there after SANDBOX_REMOVE_TIMEOUT seconds is left to the next run
    (see ManualEngine.__remove_stale_sandboxes)."""
    deadline = now() + SANDBOX_REMOVE_TIMEOUT
    while os.path.exists(sandbox):
        shutil.rmtree(sandbox, ignore_errors=True)
        if not os.path.exists(sandbox):
            return
        if now() >= deadline:
            logger.debug("Could not remove sandbox %s", sandbox)
            return
        sleep(0.1)


def _windowed(items, start, finish, limit: int) -> None:
    """Call start(item) for each item, and finish(item, handle) for each
    non-None handle start returns, with at most limit started but not yet
    finished at once -- finishing the oldest first."""
    in_flight = deque()
    for item in items:
        if len(in_flight) >= limit:
            finish(*in_flight.popleft())
        handle = start(item)
        if handle is not None:
            in_flight.append((item, handle))
    while in_flight:
        finish(*in_flight.popleft())


def _off_fast_env() -> dict:
    """Environment for _start_off_fast()'s child: htflow's own, with relative
    paths it finds the bindings and configuration by made absolute, since it
    runs in another directory; authenticating only with this platform's OS
    method (see _starter_env)."""
    env = dict(os.environ)
    env["_CONDOR_SEC_CLIENT_AUTHENTICATION_METHODS"] = _OS_AUTH_METHOD

    if env.get("PYTHONPATH"):
        env["PYTHONPATH"] = os.pathsep.join(
            os.path.abspath(entry) for entry in env["PYTHONPATH"].split(os.pathsep) if entry)

    # May also be the keyword ONLY_ENV rather than a path
    config = env.get("CONDOR_CONFIG")
    if config and os.path.exists(config):
        env["CONDOR_CONFIG"] = os.path.abspath(config)

    return env


def _start_off_fast(address: str, node_dir: Path) -> subprocess.Popen:
    """Start sending DC_OFF_FAST to the DaemonCore process at address, from
    a child process that exits 0 once the command was sent. It runs in
    node_dir, where its stderr goes to off_fast.log.

    A child, so that every starter's command can be in flight at once and
    one that hangs can be killed at a deadline: htcondor2.send_command holds
    the GIL for its whole exchange, so threads would send one at a time,
    blocking everything else. It also keeps the client configuration --
    authenticating only with this platform's OS method (see _starter_env)
    -- out of htflow's own process."""
    # In node_dir: `-c` puts the working directory first on sys.path, and a
    # workflow's own directory could hold an htcondor2.py/classad2.py. Stderr
    # to a file, not a pipe nobody reads until it exits: verbose client
    # debugging could fill a pipe and block the child.
    with open(node_dir / "off_fast.log", "w") as log:
        return subprocess.Popen(
            [sys.executable, "-c", _OFF_FAST_SCRIPT, address],
            cwd = node_dir,
            stdin = subprocess.DEVNULL,
            stdout = subprocess.DEVNULL,
            stderr = log,
            env = _off_fast_env(),
            **_isolated(),
        )


def _last_line(path: Path) -> Optional[str]:
    """The last non-empty line of a small log file, if any"""
    try:
        lines = [line for line in path.read_text().splitlines() if line.strip()]
    except OSError:
        return None
    return lines[-1].strip() if lines else None


def _node_getenv(jdl: Path) -> Optional[str]:
    """The `getenv` to build a JDL's job ad with instead of its own, so its
    job gets SHARED_ENVIRONMENT_GETENV's variables too, or None to leave it as it is.
    The JDL still has the last word: its `environment` beats anything
    imported, and its `getenv` can exclude a variable (!NAME) or all (false).

    Container jobs are left alone: HTFlow's PATH, PYTHONPATH, ... describe
    the host, and would replace the image's own."""
    desc = htcondor2.Submit(jdl.read_text())

    if (desc.get("container_image") is not None or desc.get("docker_image") is not None
            or (desc.get("universe") or "").strip().lower() in ("docker", "container")):
        return None

    key = "getenv" if desc.get("getenv") else "get_env"
    if not desc.get(key):
        # Not given, or given no value
        return SHARED_ENVIRONMENT_GETENV

    own = desc.expand(key).strip()
    if own.lower() in ("true", "false", "t", "f", "yes", "no", "1", "0"):
        return None
    names = [name for name in re.split(r"[,;\s]+", own) if name]
    if all(name.startswith("!") for name in names):
        # Only exclusions: already everything else
        return None
    return f"{SHARED_ENVIRONMENT_GETENV},{','.join(names)}"


def _executable_on_path(base: Path, ad) -> Optional[str]:
    """The absolute path on PATH of a job ad's executable, by file name, if
    there is no such file where its Cmd says; else None. condor_submit makes
    a bare name (`executable = python3`) a path in base without looking for
    it, where direct launch would find it on PATH. Container jobs are left
    alone: theirs may name a program inside the image."""
    if any(ad.get(attr) for attr in ("WantContainer", "WantDocker", "ContainerImage", "DockerImage")):
        return None

    cmd = ad.get("Cmd")
    if not cmd or (base / cmd).is_file():
        return None

    found = shutil.which(os.path.basename(cmd))
    return os.path.abspath(found) if found else None


def _dump_job_ad(jdl: Path, base: Path, job_ad: Path, cluster: int,
                 abort: Optional[Callable[[], bool]] = None) -> None:
    """Write the job ad a hand-run condor_starter reads via -job-input-ad for
    the first job a JDL queues. condor_submit -dump builds it exactly as a real
    submit would, without contacting a Schedd; base is the directory it runs
    in, so it becomes the job's Iwd unless the JDL sets `initialdir`. cluster
    is the job's ClusterId, which -dump alone would make 1 for every JDL: two
    nodes writing to e.g. $(ClusterId).out would overwrite each other's.

    condor_submit is killed, and RuntimeError raised, if it runs longer than
    DUMP_TIMEOUT seconds or abort() becomes true while it runs (polled every
    0.1s) -- so an interrupt need not wait for it."""
    submit = shutil.which("condor_submit") or "condor_submit"
    # Appended lines are taken as the JDL's last before its queue statement;
    # these override the macros condor_submit would otherwise define
    cmd = [submit, "-dump", str(job_ad), "-append", f"ClusterId = {cluster}", "-append", f"Cluster = {cluster}"]
    getenv = _node_getenv(jdl)
    if getenv is not None:
        cmd += ["-append", f"getenv = {getenv}"]
    proc = subprocess.Popen(cmd + [str(jdl)], cwd=base,
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    deadline = now() + DUMP_TIMEOUT
    while True:
        try:
            # Retrying communicate() after its timeout loses no output
            stdout, stderr = proc.communicate(timeout=0.1)
            break
        except subprocess.TimeoutExpired:
            if abort is not None and abort():
                reason = "interrupted"
            elif now() >= deadline:
                reason = f"did not finish within {DUMP_TIMEOUT} seconds"
            else:
                continue
            proc.kill()
            proc.communicate()
            raise RuntimeError(f"condor_submit -dump {reason}")

    if proc.returncode != 0:
        details = stderr.strip() or stdout.strip()
        raise RuntimeError(f"condor_submit -dump exited with code {proc.returncode}: {details}")

    # -dump writes a blank line before each job: proc 0's ad holds the cluster
    # ad's attributes plus its own, while every later proc's holds only that
    # proc's own attributes. The starter reads the whole file as one ad, so
    # later procs would override proc 0's attributes instead of being ignored:
    # keep only the first ad, which is exactly what parseNext returns. The
    # leading blank line is stripped first: older bindings (e.g. 25.0's)
    # can't parse an ad that starts with one.
    ad = classad2.parseNext(job_ad.read_text().lstrip())
    if ad is None:
        raise RuntimeError(f"condor_submit -dump wrote no job ad for {jdl} (does it queue any jobs?)")

    ad["ClusterId"] = cluster

    # A hand-run starter refuses every other universe. A scheduler universe
    # job runs where it was submitted, outside any slot, just as a local
    # universe one does; the rest need services only a Schedd provides.
    universe = ad.get("JobUniverse", _VANILLA)
    if universe == _SCHEDULER:
        ad["JobUniverse"] = _LOCAL
    elif universe not in (_VANILLA, _JAVA, _LOCAL):
        raise RuntimeError(f"condor_starter cannot run universe {universe} jobs without a Schedd "
                           "(use --no-condor-starter to launch the executable directly)")

    # On Windows a starter looks up whom to run a local universe job as, which
    # only a Schedd records. Given our own account (NTDomain, which the dump
    # does set, completes it) it uses the account it already runs as.
    if _ON_WINDOWS and ad.get("JobUniverse") == _LOCAL:
        user = _os_user()
        if user:
            ad["User"] = f"{user}@{ad.get('NTDomain') or ''}"

    executable = _executable_on_path(base, ad)
    if executable is not None:
        logger.debug("%s: executable found on PATH: %s", jdl, executable)
        ad["Cmd"] = executable

    # A hand-run starter only writes a job event log named by StarterUserLog
    # (UserLog is only honored when the starter runs under a Schedd). As a
    # reference, it is simply undefined when the JDL sets no `log`.
    ad["StarterUserLog"] = classad2.ExprTree("UserLog")
    job_ad.write_text(ad.printOld())


def _job_result(result_ad: Path) -> Optional[str]:
    """Return why the job a condor_starter reported on in its -job-output-ad
    file failed, or None if it succeeded."""
    try:
        text = result_ad.read_text()
    except FileNotFoundError:
        return "condor_starter reported no job result (job did not run)"
    except OSError as e:
        return f"could not read condor_starter's job result {result_ad}: {e}"

    # The starter appends to this file; parseOne merges every ad in it,
    # later attributes overriding earlier ones
    try:
        ad = classad2.parseOne(text)
    except ValueError as e:
        return f"could not parse condor_starter's job result {result_ad}: {e}"

    if ad.get("ExitBySignal") is True:
        return f"Died on signal {ad.get('ExitSignal', 'unknown')}"

    code = ad.get("ExitCode")
    if code is None:
        return "condor_starter reported no job exit status"
    if code != 0:
        return f"Exited with code {code}"

    return None


class ManualNode(NodeInternal):
    def __init__(self, node: dag.Node, config: Optional[ExecutionConfig] = None,
                 starter: Optional[Path] = None, workdir: Optional[Path] = None,
                 starter_env: Optional[dict] = None) -> None:
        """starter is the condor_starter to launch this node through, or None
        to launch its executable directly. workdir is the engine's absolute
        working directory, required alongside starter. starter_env is extra
        environment for the starter (see _starter_env)."""
        super().__init__(node)

        self._config = config or ExecutionConfig()
        self._proc = None
        self._starter = starter
        self._sender = None  # the process sending the starter DC_OFF_FAST (see Stop)
        self._sender_deadline = None  # when that sending is given up on
        self._killed = False  # whether Stop()/Wait() killed the process outright

        if starter is not None:
            assert workdir is not None and workdir.is_absolute()
            self._execute_dir = workdir / "execute"
            self._node_dir = workdir / "nodes" / str(node.id)
            self._result_ad = self._node_dir / "result.ad"
            self._address_file = self._node_dir / "starter.address"
            self._pid_file = self._node_dir / "starter.pid"
            self._starter_env = dict(starter_env or {})

    @property
    def process(self) -> Optional[subprocess.Popen]:
        return self._proc

    def Execute(self, abort: Optional[Callable[[], bool]] = None, **kwargs) -> None:
        """Launch this node. abort, if given, is polled while preparing a
        starter launch (see _dump_job_ad): once it is true the launch fails."""
        origin = Path(self._jdl).parent.resolve()

        if self._starter is not None:
            self._proc = self._launch_starter(origin if self._config.relative_to_source else Path.cwd(), abort)
        else:
            self._proc = self._launch_direct(origin)

        self.state = NodeState.ACTIVE

    def _launch_direct(self, origin: Path) -> subprocess.Popen:
        """Launch the JDL's executable and arguments as a plain subprocess"""
        with open(self._jdl, "r") as f:
            desc = htcondor2.Submit(f.read())

        cmd = [ desc.expand("executable") ]

        # 'arguments' is optional -- expand() raises KeyError if it's absent,
        # so gate on get() first (same shape dataflow.py uses elsewhere).
        args = ""
        if desc.get("arguments") is not None:
            args = desc.expand("arguments") or ""

        v2 = _unquote_v2(args)
        if v2 is not None:
            args = v2

        cmd += _split_arguments(args)

        logger.info("Executing: %s", " ".join(cmd))

        with ChangeDir(origin, enabled=self._config.relative_to_source):
            return subprocess.Popen(
                cmd,
                stdout = subprocess.DEVNULL,
                stderr = subprocess.DEVNULL,
            )

    def _launch_starter(self, base: Path, abort: Optional[Callable[[], bool]] = None) -> subprocess.Popen:
        """Launch the JDL's first job run by a condor_starter with no shadow"""
        self._node_dir.mkdir(parents=True, exist_ok=True)

        # Node ids count from 0, but no real HTCondor job is in cluster 0
        cluster = self._node.id + 1
        job_ad = self._node_dir / "job.ad"
        _dump_job_ad(Path(self._jdl).resolve(), base, job_ad, cluster, abort)

        # The starter appends to -job-output-ad, so a result left by an
        # earlier run would otherwise be read back as this run's. Likewise
        # an earlier run's address file would point at a dead starter.
        self._result_ad.unlink(missing_ok=True)
        self._address_file.unlink(missing_ok=True)

        cmd = [
            str(self._starter),
            "-job-input-ad", str(job_ad),
            "-job-output-ad", str(self._result_ad),
            "-job-cluster", str(cluster),
            "-job-proc", "0",
        ]

        # Keep the starter's own sandbox and log files under flowman/ rather
        # than the HTCondor installation's (likely unwritable) EXECUTE and LOG
        env = dict(os.environ)
        env.update(self._starter_env)
        env["_CONDOR_EXECUTE"] = str(self._execute_dir)
        env["_CONDOR_LOG"] = str(self._node_dir)
        env["_CONDOR_STARTER_LOG"] = str(self._node_dir / "StarterLog")
        # ...and its private condor_procd's pipe (PROCD_ADDRESS defaults to
        # $(RUN)/procd_pipe). The installation's own LOCK/RUN may not exist
        # without a running condor_master, or not be writable by HTFlow's
        # user; and each starter needs its own, or concurrent ones would
        # share a pipe.
        env["_CONDOR_LOCK"] = str(self._node_dir)
        env["_CONDOR_RUN"] = str(self._node_dir)
        if _ON_WINDOWS:
            # Here the default is named after LOCK's parent directory, which
            # every node shares. Not named after the node's own directory
            # either: a pipe's name can't exceed 256 characters.
            env["_CONDOR_PROCD_ADDRESS"] = rf"\\.\pipe\htflow_{uuid.uuid4().hex}"
        env["_CONDOR_STARTER_ADDRESS_FILE"] = str(self._address_file)
        env.update(_parent_watch_env())

        logger.info("Executing: %s", " ".join(cmd))

        proc = subprocess.Popen(
            cmd,
            stdin = subprocess.DEVNULL,
            stdout = subprocess.DEVNULL,
            stderr = subprocess.DEVNULL,
            env = env,
            **_isolated(),
        )

        # So a later run can wait for this starter, should htflow die
        # before reaping it (see ManualEngine.__await_orphaned_starters)
        try:
            write_pid_file(self._pid_file, proc.pid)
        except OSError as e:
            # It is running regardless, so must be tracked like any other
            logger.warning("Could not record condor_starter %d for node %s in %s (%s): should this run die, "
                           "the next one won't wait for it", proc.pid, self._jdl, self._pid_file, e)
            _remove(self._pid_file)
        return proc

    def Reaped(self) -> None:
        """This node's process has exited and been reaped: forget its pid,
        which the OS may now reuse for anything"""
        if self._starter is not None:
            _remove(self._pid_file)
            _remove_procd_pipes(self._node_dir)
            # A killed starter's job may still be running in its sandbox
            if _ON_WINDOWS and not self._killed:
                _remove_sandbox(self._execute_dir / f"dir_{self._proc.pid}")

    def CheckExit(self) -> Optional[str]:
        """Return why this node's exited process failed, or None if it succeeded"""
        code = self._proc.returncode

        if self._starter is None:
            return None if code == 0 else f"Exited with code {code}"

        # A starter's own exit code only says whether the starter worked;
        # the job's result is in the output ad it writes
        if code != 0:
            return f"condor_starter exited with code {code} (see {self._node_dir / 'StarterLog'})"

        return _job_result(self._result_ad)

    def _read_starter_address(self, deadline: float) -> Optional[str]:
        """The running starter's command address, waiting until deadline (a
        time()) for a just-launched one to write it; None if it never does
        (or the starter has already exited)"""
        while True:
            address = _read_address(self._address_file)
            if address is not None:
                return address

            if self._proc.poll() is not None or now() >= deadline:
                return None
            sleep(0.1)

    def _kill(self) -> None:
        """Kill this node's process outright"""
        self._killed = True
        self._proc.kill()

    @property
    def shutdown_in_flight(self) -> bool:
        """Whether Stop() started sending DC_OFF_FAST that FinishShutdown()
        hasn't yet checked on"""
        return self._sender is not None

    def Stop(self, address_deadline: Optional[float] = None) -> None:
        """Start terminating this node's running process, without waiting
        for it (see FinishShutdown and Wait). A starter is sent DC_OFF_FAST
        from a child process (see _start_off_fast), which is given until
        STARTER_SHUTDOWN_TIMEOUT seconds from now; one that hasn't written its
        command address by address_deadline (a time(); default
        STARTER_ADDRESS_TIMEOUT seconds from now), or whose command can't be
        started, is killed."""
        if self._proc.poll() is not None:
            # Already exited, just not reaped by Update() yet
            return

        if self._starter is None:
            self._kill()
            return

        if address_deadline is None:
            address_deadline = now() + STARTER_ADDRESS_TIMEOUT

        # DaemonCore fast shutdown: the starter kills the job and removes its
        # sandbox. Killing the starter outright would leave both behind, so
        # that is only the fallback.
        address = self._read_starter_address(address_deadline)
        if address is None:
            if self._proc.poll() is None:
                logger.warning("condor_starter for node %s never wrote its address to %s: killing it",
                               self._jdl, self._address_file)
                self._kill()
            return

        try:
            self._sender = _start_off_fast(address, self._node_dir)
            self._sender_deadline = now() + STARTER_SHUTDOWN_TIMEOUT
        except Exception as e:
            logger.warning("Failed to send condor_starter for node %s a fast shutdown command (%s): killing it",
                           self._jdl, e)
            self._kill()

    def FinishShutdown(self) -> None:
        """Wait for the DC_OFF_FAST Stop() started sending, if any, to be
        sent. The starter is killed if sending failed, or hasn't finished by
        its deadline -- killing that sender too."""
        if self._sender is None:
            return
        sender, self._sender = self._sender, None

        try:
            code = sender.wait(timeout=max(0.0, self._sender_deadline - now()))
        except subprocess.TimeoutExpired:
            logger.warning("Sending condor_starter for node %s a fast shutdown command did not finish in time: "
                           "killing it", self._jdl)
            sender.kill()
            sender.wait()
            self._kill()
            return

        if code != 0:
            logger.warning("Failed to send condor_starter for node %s a fast shutdown command (%s): killing it",
                           self._jdl, _last_line(self._node_dir / "off_fast.log") or f"exit code {code}")
            self._kill()

    def Wait(self, deadline: Optional[float] = None) -> None:
        """Wait for this node's stopped process to exit (after
        FinishShutdown(), for a starter). A starter that wasn't killed is
        killed if it is still going at deadline (a time(); default
        STARTER_SHUTDOWN_TIMEOUT seconds from now)."""
        if self._starter is not None:
            self.FinishShutdown()
            if not self._killed:
                if deadline is None:
                    deadline = now() + STARTER_SHUTDOWN_TIMEOUT
                try:
                    self._proc.wait(timeout=max(0.0, deadline - now()))
                    self.Reaped()
                    return
                except subprocess.TimeoutExpired:
                    logger.warning("condor_starter for node %s did not shut down in time: killing it", self._jdl)
                    self._kill()

        self._proc.wait()
        self.Reaped()


class ManualDag(DagInternal):
    def _prepare(self, node: dag.Node) -> None:
        """Internal specific node preparations"""
        node.internal.state = NodeState.READY


class ManualEngine(Engine):
    """Dataflow engine to manually execute tasks"""
    EXIT_SUCCESS = 0
    EXIT_FAILURE = 1

    def __init__(self, dag: dag.Dag, config: Optional[ExecutionConfig] = None) -> None:
        super().__init__(config)

        self.AcquireLock()

        try:
            self._dag = dag
            self._dag.internal = ManualDag()

            workdir = self.workdir.resolve()
            starter = self.__choose_starter()
            # Whatever the launch mode: direct launches would run alongside
            # an orphaned starter's job just the same
            unknown = self.__await_orphaned_starters(workdir / "nodes")
            starter_env = None
            if starter is not None:
                (workdir / "execute").mkdir(exist_ok=True)
                self.__remove_stale_sandboxes(workdir / "execute", unknown)
                starter_env = _starter_env()
                logger.info("Launching nodes through %s", starter)

            for node in self._dag:
                node.internal = ManualNode(node, config=self.config, starter=starter,
                                           workdir=workdir, starter_env=starter_env)

            self._had_failure = False
            self._exited = False

            self._state_file = self.workdir / "manual.state"
        except:
            self.ReleaseLock()
            raise

    @staticmethod
    def __await_orphaned_starters(nodes_dir: Path) -> set:
        """Wait for condor_starters an earlier run left running -- e.g. one
        SIGKILLed, so it never ran Cleanup() -- to shut themselves down
        (see _parent_watch_env) before anything is relaunched into their
        node directories. Raises EngineSetupError if one is still alive
        after ORPHAN_WAIT_TIMEOUT seconds.

        Only called holding the lock, so a starter of ours still running
        belongs to no live run. A starter's pid file is removed once it is
        reaped, so a leftover one names a starter whose run died first.
        One whose pid was since reused is recognized by its start time (see
        live_starter), but not infallibly, so it is only ever waited on,
        never killed.

        One left by a run on another host can't be checked on from here, so
        it is only warned about. Returns the pids of those."""
        leftovers = []
        unknown = set()
        for pid_file in sorted(nodes_dir.glob("*/starter.pid")):
            foreign = foreign_starter(pid_file)
            if foreign is not None:
                logger.warning("Cannot tell whether condor_starter %d, left by an earlier run on host %s in %s, is still "
                               "running: continuing regardless. If it is, its job may now run twice at once.",
                               *foreign, pid_file.parent)
                unknown.add(foreign[0])
                _remove(pid_file)
                continue

            pid = live_starter(pid_file)
            if pid is not None:
                leftovers.append((pid_file, pid))
            else:
                _remove(pid_file)
                _remove_procd_pipes(pid_file.parent)

        for pid_file, pid in leftovers:
            logger.warning("Waiting for condor_starter %d left running by an earlier run in %s to shut down",
                           pid, pid_file.parent)

        deadline = now() + ORPHAN_WAIT_TIMEOUT
        for pid_file, pid in leftovers:
            while pid_alive(pid) and now() < deadline:
                sleep(0.1)
            if pid_alive(pid):
                raise EngineSetupError(
                    f"condor_starter {pid} left running by an earlier run in {pid_file.parent} "
                    "did not shut down: stop it, then run again")
            _remove(pid_file)
            _remove_procd_pipes(pid_file.parent)

        return unknown

    @staticmethod
    def __remove_stale_sandboxes(execute_dir: Path, unknown: set) -> None:
        """Remove sandboxes left by an earlier run's starters that were
        killed rather than shut down cleanly (a starter removes its own on a
        clean shutdown). Only called holding the lock, after
        __await_orphaned_starters; a sandbox whose starter (the pid in its
        dir_<pid> name) is somehow still alive, or is one of unknown -- another
        host's, so it may be -- is left alone regardless."""
        stale = []
        for sandbox in execute_dir.glob("dir_*"):
            try:
                pid = int(sandbox.name[len("dir_"):])
            except ValueError:
                continue
            if pid in unknown or pid_alive(pid):
                logger.warning("Leaving sandbox %s alone: its condor_starter (pid %d) may still be running",
                               sandbox, pid)
                continue
            stale.append(sandbox)
        if stale:
            logger.info("Removing %d sandboxes left by earlier condor_starters in %s", len(stale), execute_dir)
        for sandbox in stale:
            shutil.rmtree(sandbox, ignore_errors=True)

    def __choose_starter(self) -> Optional[Path]:
        """The condor_starter to launch nodes through, or None to launch them
        directly, per config.condor_starter (see ExecutionConfig)"""
        wanted = self.config.condor_starter
        if wanted is False:
            logger.info("condor_starter disabled: launching node executables directly")
            return None

        if _running_as_root():
            if wanted:
                raise EngineSetupError("--condor-starter: a condor_starter refuses to run jobs as root")
            logger.info("Running as root, which condor_starter refuses to run jobs as: "
                        "launching node executables directly")
            return None

        starter = _find_starter()
        if starter is None:
            if wanted:
                raise EngineSetupError("--condor-starter: found no usable condor_starter (needs condor_submit "
                                       "on PATH, and HTCondor's STARTER setting naming a real binary)")
            logger.info("No usable condor_starter found: launching node executables directly")

        return starter

    def __exit(self) -> None:
        # Once only: Cleanup() can follow Terminate()'s own call, if an
        # interrupt lands just as the run finishes
        if self._exited:
            return
        self._exited = True

        if self._had_failure:
            logger.error("####### Failed Nodes #######")

            for node in self._dag:
                if node.internal.IsFailed():
                    logger.error("    Node %s > %s", node.internal.jdl, node.internal.failure)

            logger.error("############################")

        self.ReleaseLock()

    def Bootstrap(self) -> None:
        """Manual dataflow bootstrap"""
        for node in self._dag.roots:
            if node.internal.IsBlocked():
                self._dag.internal.prepare(node)
            else:
                logger.debug("Root node %s skipping prepare due to intitial state %s", node.internal.jdl, node.internal.state.name)

    def Cleanup(self) -> None:
        """Manual dataflow final cleanup"""
        num_active = len(self._dag.internal.active_nodes)

        if num_active == 0:
            # Nothing to stop, but still report failures and release the lock
            self.__exit()
            return

        logger.info("Cleaning up %d active nodes", num_active)

        # Stop all active node processes, with at most
        # MAX_CONCURRENT_SHUTDOWNS shutdown commands in flight at once. Each
        # node shares one deadline for its starter's address (rather than
        # getting its own), so stopping many just-launched starters takes no
        # longer than stopping one.
        address_deadline = now() + STARTER_ADDRESS_TIMEOUT

        def stop(node):
            try:
                node.internal.Stop(address_deadline)
            except Exception as e:
                logger.warning("Failed to stop node %s: %s", node.internal.jdl, e)
                return None
            return node if node.internal.shutdown_in_flight else None

        def finish(node, _):
            try:
                node.internal.FinishShutdown()
            except Exception as e:
                logger.warning("Failed to stop node %s: %s", node.internal.jdl, e)

        _windowed((self._dag[i] for i in self._dag.internal.active_nodes
                   if self._dag[i].internal.process is not None),
                  stop, finish, MAX_CONCURRENT_SHUTDOWNS)

        # Wait for all processes to finish, again against one shared deadline.
        # One that can't be waited on mustn't stop the rest being waited on,
        # nor the failure summary and lock release.
        deadline = now() + STARTER_SHUTDOWN_TIMEOUT
        try:
            for i in self._dag.internal.active_nodes:
                if self._dag[i].internal.process is not None:
                    logger.info("Awaiting node %s task termination", self._dag[i].internal.jdl)
                    try:
                        self._dag[i].internal.Wait(deadline)
                    except Exception as e:
                        logger.warning("Failed to wait on node %s: %s", self._dag[i].internal.jdl, e)
        finally:
            self.__exit()

    def Execute(self) -> None:
        """Manual dataflow execute of nodes"""
        attempted = list()
        limit = self.config.max_active_nodes

        for idx, i in enumerate(self._dag.internal.ready_nodes):
            if self.interrupt_pending:
                # About to be cleaned up: launching more would only mean
                # stopping them again
                logger.info("Interrupted: not launching %d more nodes", len(self._dag.internal.ready_nodes) - idx)
                break

            if limit != -1 and len(self._dag.internal.active_nodes) >= limit:
                logger.debug("Max limit of active nodes %d reached: Deferring execution of %d nodes", limit, len(self._dag.internal.ready_nodes) - idx)
                break

            attempted.append(i)

            node = self._dag[i]
            logger.info("Executing node %s", node.internal.jdl)
            try:
                node.internal.Execute(abort=lambda: self.interrupt_pending)
                self._dag.internal.active_nodes.add(node.id)
            except Exception as e:
                self._had_failure = True
                node.internal.Fail(self._dag, str(e))
                logger.error("Failed to execute node %s task: %s", node.internal.jdl, e)

        self._dag.internal.ready_nodes.difference_update(attempted)


    def Recover(self) -> None:
        """Manual dataflow recovery"""
        if self._state_file.exists():
            logger.info("### Recovering state from %s", self._state_file)
            with open(self._state_file, "r") as f:
                for line in f:
                    _, _, _, jdl = line.strip().split(maxsplit=3)
                    located = False
                    for node in self._dag:
                        if node.internal.jdl == Path(jdl):
                            if node.internal.IsReady():
                                self._dag.internal.ready_nodes.remove(node.id)
                            node.internal.Done(self._dag)
                            located = True
                            break

                    if not located:
                        raise RuntimeError(f"State recovery failed to find node with {jdl}")

            logger.info("### Recovery finished")

    def Terminate(self) -> Optional[int]:
        """Manual dataflow termination check"""
        # Quick check for we are running things still so don't terminate
        if len(self._dag.internal) > 0:
            return None

        success = True

        for node in self._dag:
            if not node.internal.IsTerminal():
                return None
            elif not node.internal.IsSuccess():
                success = False

        self.__exit()

        logger.info("Dataflow execution finished: %s", "Success" if success else "Failed")

        return self.EXIT_SUCCESS if success else self.EXIT_FAILURE

    def Update(self) -> None:
        """Manual dataflow state update"""
        exited = list()

        for i in self._dag.internal.active_nodes:
            node = self._dag[i]
            if node.internal.process.poll() is not None:
                # NOTE: Current code will cause deadlock if subprocess.Popen is changed to use PIPEs
                exited.append(node.id)

                node.internal.Reaped()
                failure = node.internal.CheckExit()
                # In starter mode the process is the starter, whose own exit
                # code says nothing about the job's: report the verdict
                logger.info("Node %s finished: %s", node.internal.jdl, failure or "success")
                if failure is None:
                    node.internal.Done(self._dag)
                    with open(self._state_file, "a") as f:
                        f.write(f"*** FINISHED {now()} {node.internal.jdl}\n")
                else:
                    self._had_failure = True
                    node.internal.Fail(self._dag, failure)

        self._dag.internal.active_nodes.difference_update(exited)
