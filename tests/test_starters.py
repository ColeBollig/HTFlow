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

# htflow.utils.starters: telling whether a starter.pid file's starter is still
# running. Uses real (non-HTCondor) child processes, so the per-platform
# process lookups are exercised wherever the suite runs.

import os
import socket
import subprocess
import sys
import time
import pytest

from htflow.utils import starters


@pytest.fixture
def child():
    """A running process standing in for a condor_starter"""
    proc = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(120)"])
    yield proc
    proc.kill()
    proc.wait()


@pytest.fixture
def pid_file(tmp_path):
    path = tmp_path / "nodes" / "0" / "starter.pid"
    path.parent.mkdir(parents=True)
    return path


class TestPidAlive:
    def test_own_process_alive(self):
        assert starters.pid_alive(os.getpid()) is True

    def test_exited_process_not_alive(self):
        proc = subprocess.Popen([sys.executable, "-c", "pass"])
        proc.wait()
        assert starters.pid_alive(proc.pid) is False

    @pytest.mark.skipif(os.name == "nt", reason="Windows has no zombies")
    def test_unreaped_process_not_alive(self):
        """As an orphan stays where PID 1 never reaps (some containers)"""
        proc = subprocess.Popen([sys.executable, "-c", "pass"])
        deadline = time.time() + 30
        while starters.pid_alive(proc.pid):
            assert time.time() < deadline
            time.sleep(0.05)
        os.kill(proc.pid, 0)  # still there: not reaped
        proc.wait()


class TestProcessStart:
    def test_just_started(self, child):
        assert starters._process_start(child.pid) == pytest.approx(time.time(), abs=10)

    def test_no_such_process(self):
        # Not one that has exited: Windows still finds those while anything
        # (here, its Popen) holds a handle to them
        assert starters._process_start(0x7ffffffc) is None

    @pytest.mark.skipif(os.name == "nt" or os.getuid() == 0, reason="needs a POSIX non-root user")
    def test_another_users_process(self):
        with pytest.raises(PermissionError):
            starters._process_start(1)

    @pytest.mark.skipif(os.name == "nt", reason="Windows has no ps")
    @pytest.mark.parametrize("etime, seconds", [
        ("00:07", 7), ("   02:03", 123), ("01:00:00", 3600), ("2-03:04:05", 183845),
    ])
    def test_ps_elapsed_time(self, monkeypatch, etime, seconds):
        monkeypatch.setattr(starters.os, "name", "posix")
        monkeypatch.setattr(starters.sys, "platform", "darwin")
        monkeypatch.setattr(starters.subprocess, "run",
                            lambda cmd, **kw: subprocess.CompletedProcess(cmd, 0, stdout=f"{etime}\n"))
        monkeypatch.setattr(starters, "now", lambda: 1_000_000.0)
        assert starters._process_start(os.getpid()) == 1_000_000.0 - seconds


class TestLiveStarter:
    def test_running(self, child, pid_file):
        starters.write_pid_file(pid_file, child.pid)
        assert starters.live_starter(pid_file) == child.pid

    def test_exited(self, child, pid_file):
        starters.write_pid_file(pid_file, child.pid)
        child.kill()
        child.wait()
        assert starters.live_starter(pid_file) is None

    @pytest.mark.parametrize("offset", [-3600, 3600])
    def test_reused_pid(self, child, pid_file, offset):
        """The process with that pid started long after, or before, the
        starter did"""
        pid_file.write_text(f"{child.pid} {time.time() + offset} {socket.gethostname()}\n")
        assert starters.live_starter(pid_file) is None

    def test_other_host(self, child, pid_file):
        pid_file.write_text(f"{child.pid} {time.time()} elsewhere.example\n")
        assert starters.live_starter(pid_file) is None
        assert starters.foreign_starter(pid_file) == (child.pid, "elsewhere.example")
        assert starters.foreign_starters(pid_file.parent.parent) == [(pid_file, child.pid, "elsewhere.example")]

    def test_this_host_not_foreign(self, child, pid_file):
        starters.write_pid_file(pid_file, child.pid)
        assert starters.foreign_starter(pid_file) is None

    def test_unknown_start_time_assumed_live(self, child, pid_file, monkeypatch):
        starters.write_pid_file(pid_file, child.pid)
        monkeypatch.setattr(starters, "_process_start", lambda pid: None)
        assert starters.live_starter(pid_file) == child.pid

    def test_someone_elses_process(self, child, pid_file, monkeypatch):
        def denied(pid):
            raise PermissionError
        starters.write_pid_file(pid_file, child.pid)
        monkeypatch.setattr(starters, "_process_start", denied)
        assert starters.live_starter(pid_file) is None

    @pytest.mark.parametrize("text", ["", "garbage", "1 garbage host", "1 2.0"])
    def test_unreadable(self, pid_file, text):
        pid_file.write_text(text)
        assert starters.live_starter(pid_file) is None

    def test_missing(self, pid_file):
        assert starters.live_starter(pid_file) is None


class TestLiveStarters:
    def test_only_live_ones(self, child, pid_file):
        starters.write_pid_file(pid_file, child.pid)
        other = pid_file.parent.parent / "1" / "starter.pid"
        other.parent.mkdir()
        other.write_text("garbage")
        assert starters.live_starters(pid_file.parent.parent) == [(pid_file, child.pid)]

    def test_no_nodes_directory(self, tmp_path):
        assert starters.live_starters(tmp_path / "nodes") == []
