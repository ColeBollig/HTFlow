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

"""Finding condor_starters that an earlier `execute manual` left running.
Free of HTCondor imports, so `htflow cleanup` can use it too."""

from pathlib import Path
from time import time as now
from typing import List, Optional, Tuple
import os
import socket
import subprocess
import sys

# How far from its recorded launch a process may appear to have started and
# still be taken for the starter itself (clock granularity/skew)
START_TIME_SLACK = 60


def pid_alive(pid: int) -> bool:
    """Whether a process with this pid is running (whatever it is). One that
    has exited but was never reaped -- as an orphan isn't in a container whose
    PID 1 is no real init -- is not."""
    if os.name == "nt":
        import ctypes
        from ctypes import wintypes
        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        # Declared, so a HANDLE isn't truncated to the default C int return
        kernel32.OpenProcess.argtypes = (wintypes.DWORD, wintypes.BOOL, wintypes.DWORD)
        kernel32.OpenProcess.restype = wintypes.HANDLE
        kernel32.GetExitCodeProcess.argtypes = (wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD))
        kernel32.GetExitCodeProcess.restype = wintypes.BOOL
        kernel32.CloseHandle.argtypes = (wintypes.HANDLE,)
        kernel32.CloseHandle.restype = wintypes.BOOL

        handle = kernel32.OpenProcess(0x1000, False, pid)  # PROCESS_QUERY_LIMITED_INFORMATION
        if not handle:
            return ctypes.get_last_error() == 5  # ERROR_ACCESS_DENIED: exists, someone else's
        try:
            code = wintypes.DWORD()
            return bool(kernel32.GetExitCodeProcess(handle, ctypes.byref(code))) and code.value == 259  # STILL_ACTIVE
        finally:
            kernel32.CloseHandle(handle)

    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return not _is_zombie(pid)


def _proc_stat(pid: int) -> List[str]:
    """Linux: the fields of /proc/<pid>/stat from the process state on, i.e.
    after the parenthesized name, which may itself hold spaces"""
    return Path(f"/proc/{pid}/stat").read_text().rpartition(")")[2].split()


def _ps(pid: int, field: str) -> str:
    """Other POSIX platforms: one field of `ps` output for a process"""
    res = subprocess.run(["ps", "-p", str(pid), "-o", f"{field}="],
                         capture_output=True, text=True, timeout=30)
    return res.stdout.strip()


def _is_zombie(pid: int) -> bool:
    """POSIX: whether a process has exited, but not been reaped. False if
    that can't be told."""
    try:
        # Not ps on Linux: minimal containers lack it
        state = _proc_stat(pid)[0] if sys.platform.startswith("linux") else _ps(pid, "stat")
    except (OSError, IndexError, subprocess.TimeoutExpired):
        return False
    return state.startswith("Z")


def _process_start(pid: int) -> Optional[float]:
    """When a process started (a time()), or None if that can't be told.
    Raises PermissionError if it is another user's (on Windows, if we aren't
    allowed to look at it)."""
    if os.name == "nt":
        import ctypes
        from ctypes import wintypes
        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel32.OpenProcess.argtypes = (wintypes.DWORD, wintypes.BOOL, wintypes.DWORD)
        kernel32.OpenProcess.restype = wintypes.HANDLE
        kernel32.GetProcessTimes.argtypes = (wintypes.HANDLE,) + (ctypes.POINTER(wintypes.FILETIME),) * 4
        kernel32.GetProcessTimes.restype = wintypes.BOOL
        kernel32.CloseHandle.argtypes = (wintypes.HANDLE,)
        kernel32.CloseHandle.restype = wintypes.BOOL

        handle = kernel32.OpenProcess(0x1000, False, pid)  # PROCESS_QUERY_LIMITED_INFORMATION
        if not handle:
            if ctypes.get_last_error() == 5:  # ERROR_ACCESS_DENIED
                raise PermissionError(f"cannot query process {pid}")
            return None
        try:
            times = [wintypes.FILETIME() for _ in range(4)]
            if not kernel32.GetProcessTimes(handle, *(ctypes.byref(t) for t in times)):
                return None
            # 100ns ticks since 1601
            return ((times[0].dwHighDateTime << 32) + times[0].dwLowDateTime) / 1e7 - 11644473600
        finally:
            kernel32.CloseHandle(handle)

    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return None

    try:
        if sys.platform.startswith("linux"):
            ticks = int(_proc_stat(pid)[19])
            uptime = float(Path("/proc/uptime").read_text().split()[0])
            return now() - (uptime - ticks / os.sysconf("SC_CLK_TCK"))

        # Elapsed time, as [[dd-]hh:]mm:ss
        days, _, clock = _ps(pid, "etime").rpartition("-")
        elapsed = 0
        for part in clock.split(":"):
            elapsed = elapsed * 60 + int(part)
        return now() - (int(days or 0) * 86400 + elapsed)
    except (OSError, ValueError, IndexError, subprocess.TimeoutExpired):
        return None


def write_pid_file(pid_file: Path, pid: int) -> None:
    """Record a just-launched starter's pid, launch time and host"""
    pid_file.write_text(f"{pid} {now()} {socket.gethostname()}\n")


def _read_pid_file(pid_file: Path) -> Optional[Tuple[int, float, str]]:
    """The (pid, launch time, host) in a starter.pid file, or None if it is
    missing or unreadable"""
    try:
        pid, launched, host = pid_file.read_text().split()
        return int(pid), float(launched), host
    except (OSError, ValueError):
        return None


def foreign_starter(pid_file: Path) -> Optional[Tuple[int, str]]:
    """The (pid, host) in a starter.pid file written on another host (e.g.
    flowman/ is on a shared filesystem), else None. Whether that starter is
    still running can't be told from here."""
    record = _read_pid_file(pid_file)
    if record is None or record[2] == socket.gethostname():
        return None
    return record[0], record[2]


def live_starter(pid_file: Path) -> Optional[int]:
    """The pid in a starter.pid file if that starter is still running on this
    host, else None. A process that started at another time than the recorded
    launch, or is another user's, merely has the same pid; one whose start
    time can't be told is assumed to be the starter."""
    record = _read_pid_file(pid_file)
    if record is None:
        return None
    pid, launched, host = record

    if host != socket.gethostname() or not pid_alive(pid):
        return None
    try:
        started = _process_start(pid)
    except PermissionError:
        # We may always look at our own processes
        return None
    if started is not None and abs(started - launched) > START_TIME_SLACK:
        return None
    return pid


def live_starters(nodes_dir: Path) -> List[Tuple[Path, int]]:
    """Every (pid file, pid) under flowman/nodes/ whose starter still runs on
    this host"""
    found = ((pid_file, live_starter(pid_file)) for pid_file in sorted(nodes_dir.glob("*/starter.pid")))
    return [(pid_file, pid) for pid_file, pid in found if pid is not None]


def foreign_starters(nodes_dir: Path) -> List[Tuple[Path, int, str]]:
    """Every (pid file, pid, host) under flowman/nodes/ from another host"""
    found = ((pid_file, foreign_starter(pid_file)) for pid_file in sorted(nodes_dir.glob("*/starter.pid")))
    return [(pid_file, *starter) for pid_file, starter in found if starter is not None]
