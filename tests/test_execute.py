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

import os
import sys
import json
import logging
import signal
import socket
import subprocess
import time
import unittest.mock as unittest_mock
import classad2
import pytest
from pathlib import Path
from unittest.mock import patch

from htflow.__main__ import main
from htflow.config import ExecutionConfig
from htflow.dataflow import HTCondorDataFlow
from htflow.engines import manual as manual_engine_module
from htflow.engines import monitor as monitor_engine_module
from htflow.engines.manual import ManualEngine
from htflow.utils import starters as starters_module
from htflow.utils.directory import ChangeDir
from htflow.utils.filelock import lock_exclusive_nonblocking, unlock


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def run_execute(*args, log_file, cwd=None):
    """Invoke `htflow execute manual` with DEBUG logging to log_file.

    Argument order: htflow [global-flags] execute manual [execute-flags] [--jdl ...]
    The positional 'engine' arg ("manual") precedes --jdl to prevent nargs="+"
    from consuming it.
    """
    argv = [
        "htflow",
        "--log-level", "DEBUG",
        "--log-file", str(log_file),
        "execute", "manual",
        "--interval", "0.01",
        *args,
    ]
    with patch.object(sys, "argv", argv):
        try:
            if cwd is not None:
                with ChangeDir(cwd):
                    main()
            else:
                main()
            return 0
        except SystemExit as e:
            return e.code


def exec_order(exec_log_path):
    """Return list of task IDs in the order they were written to exec_log_path."""
    if not exec_log_path.exists():
        return []
    return [int(line) for line in exec_log_path.read_text().splitlines() if line.strip()]


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture(scope="session")
def task_script():
    return Path(__file__).parent / "task.py"


@pytest.fixture
def make_jdl(tmp_path, task_script):
    def _make(name, task_id, *, exit_code=0, inputs=None, outputs=None, log="exec.log"):
        lines = [
            f"executable = {sys.executable}",
            f"arguments = {str(task_script)} --id {task_id} --log {log} --exit-code {exit_code}",
        ]
        if inputs:
            lines.append(f"transfer_input_files = {','.join(inputs)}")
        if outputs:
            lines.append(f"transfer_output_files = {','.join(outputs)}")
        lines.append("queue")
        p = tmp_path / f"{name}.sub"
        p.write_text("\n".join(lines) + "\n")
        return p
    return _make


@pytest.fixture
def htflow_log(tmp_path):
    return tmp_path / "htflow.log"


@pytest.fixture
def exec_log(tmp_path):
    return tmp_path / "exec.log"


@pytest.fixture(autouse=True)
def isolated_workdir(tmp_path, monkeypatch):
    """Each test runs from its own tmp_path so flowman/ is isolated per-test.

    Without this, all tests share ./flowman/manual.state in the project root and
    Recover() would try to match prior-test JDL paths against the current DAG,
    raising RuntimeError on every test after the first.
    """
    monkeypatch.chdir(tmp_path)


@pytest.fixture(autouse=True)
def reset_logging():
    """Remove all root logger handlers after each test to prevent handler
    accumulation across tests (setup_logging adds a new FileHandler each call)."""
    yield
    root = logging.getLogger()
    for handler in root.handlers[:]:
        try:
            handler.close()
        except Exception:
            pass
        root.removeHandler(handler)
    root.setLevel(logging.WARNING)
    logging.disable(logging.NOTSET)


# ---------------------------------------------------------------------------
# Single node
# ---------------------------------------------------------------------------

class TestExecuteSingle:
    def test_success(self, make_jdl, htflow_log):
        a = make_jdl("a", task_id=1)
        assert run_execute("--jdl", str(a), log_file=htflow_log) == 0

    def test_failure(self, make_jdl, htflow_log):
        a = make_jdl("a", task_id=1, exit_code=1)
        assert run_execute("--jdl", str(a), log_file=htflow_log) == 1

    def test_bad_executable(self, tmp_path, htflow_log):
        jdl = tmp_path / "bad.sub"
        jdl.write_text("executable = /nonexistent/exe\nqueue\n")
        assert run_execute("--jdl", str(jdl), log_file=htflow_log) == 1

    def test_htflow_log_written(self, make_jdl, htflow_log):
        a = make_jdl("a", task_id=1)
        run_execute("--jdl", str(a), log_file=htflow_log)
        assert htflow_log.exists()
        content = htflow_log.read_text()
        assert len(content) > 0
        assert "DEBUG" in content


# ---------------------------------------------------------------------------
# Linear chain: A → B → C
# ---------------------------------------------------------------------------

class TestExecuteLinear:
    def test_all_success(self, make_jdl, htflow_log):
        a = make_jdl("a", task_id=1, outputs=["a.dne"])
        b = make_jdl("b", task_id=2, inputs=["a.dne"], outputs=["b.dne"])
        c = make_jdl("c", task_id=3, inputs=["b.dne"])
        assert run_execute("--jdl", str(a), str(b), str(c), log_file=htflow_log) == 0

    def test_first_fails(self, make_jdl, htflow_log):
        a = make_jdl("a", task_id=1, exit_code=1, outputs=["a.dne"])
        b = make_jdl("b", task_id=2, inputs=["a.dne"], outputs=["b.dne"])
        c = make_jdl("c", task_id=3, inputs=["b.dne"])
        assert run_execute("--jdl", str(a), str(b), str(c), log_file=htflow_log) == 1

    def test_middle_fails(self, make_jdl, htflow_log):
        a = make_jdl("a", task_id=1, outputs=["a.dne"])
        b = make_jdl("b", task_id=2, exit_code=1, inputs=["a.dne"], outputs=["b.dne"])
        c = make_jdl("c", task_id=3, inputs=["b.dne"])
        assert run_execute("--jdl", str(a), str(b), str(c), log_file=htflow_log) == 1

    def test_ordering(self, make_jdl, htflow_log, exec_log):
        a = make_jdl("a", task_id=1, outputs=["a.dne"])
        b = make_jdl("b", task_id=2, inputs=["a.dne"], outputs=["b.dne"])
        c = make_jdl("c", task_id=3, inputs=["b.dne"])
        run_execute("--jdl", str(a), str(b), str(c), log_file=htflow_log)
        assert exec_order(exec_log) == [1, 2, 3]


# ---------------------------------------------------------------------------
# Diamond: top → (left, right) → bottom
# ---------------------------------------------------------------------------

class TestExecuteDiamond:
    def test_all_success(self, make_jdl, htflow_log):
        top    = make_jdl("top",    task_id=1, outputs=["top.dne"])
        left   = make_jdl("left",   task_id=2, inputs=["top.dne"], outputs=["left.dne"])
        right  = make_jdl("right",  task_id=3, inputs=["top.dne"], outputs=["right.dne"])
        bottom = make_jdl("bottom", task_id=4, inputs=["left.dne", "right.dne"])
        assert run_execute("--jdl", str(top), str(left), str(right), str(bottom), log_file=htflow_log) == 0

    def test_left_fails(self, make_jdl, htflow_log):
        top    = make_jdl("top",    task_id=1, outputs=["top.dne"])
        left   = make_jdl("left",   task_id=2, exit_code=1, inputs=["top.dne"], outputs=["left.dne"])
        right  = make_jdl("right",  task_id=3, inputs=["top.dne"], outputs=["right.dne"])
        bottom = make_jdl("bottom", task_id=4, inputs=["left.dne", "right.dne"])
        assert run_execute("--jdl", str(top), str(left), str(right), str(bottom), log_file=htflow_log) == 1

    def test_both_branches_fail(self, make_jdl, htflow_log):
        top    = make_jdl("top",    task_id=1, outputs=["top.dne"])
        left   = make_jdl("left",   task_id=2, exit_code=1, inputs=["top.dne"], outputs=["left.dne"])
        right  = make_jdl("right",  task_id=3, exit_code=1, inputs=["top.dne"], outputs=["right.dne"])
        bottom = make_jdl("bottom", task_id=4, inputs=["left.dne", "right.dne"])
        assert run_execute("--jdl", str(top), str(left), str(right), str(bottom), log_file=htflow_log) == 1

    def test_ordering(self, make_jdl, htflow_log, exec_log):
        top    = make_jdl("top",    task_id=1, outputs=["top.dne"])
        left   = make_jdl("left",   task_id=2, inputs=["top.dne"], outputs=["left.dne"])
        right  = make_jdl("right",  task_id=3, inputs=["top.dne"], outputs=["right.dne"])
        bottom = make_jdl("bottom", task_id=4, inputs=["left.dne", "right.dne"])
        run_execute("--jdl", str(top), str(left), str(right), str(bottom), log_file=htflow_log)
        order = exec_order(exec_log)
        assert len(order) == 4
        assert order[0] == 1                  # top runs first
        assert set(order[1:3]) == {2, 3}      # left and right run in parallel (any order)
        assert order[3] == 4                  # bottom runs last


# ---------------------------------------------------------------------------
# Fan-out: root → (a, b, c)  — no shared convergence node
# ---------------------------------------------------------------------------

class TestExecuteFanOut:
    def test_all_success(self, make_jdl, htflow_log):
        root = make_jdl("root", task_id=1, outputs=["root.dne"])
        a    = make_jdl("a",    task_id=2, inputs=["root.dne"])
        b    = make_jdl("b",    task_id=3, inputs=["root.dne"])
        c    = make_jdl("c",    task_id=4, inputs=["root.dne"])
        assert run_execute("--jdl", str(root), str(a), str(b), str(c), log_file=htflow_log) == 0

    def test_one_leaf_fails(self, make_jdl, htflow_log, exec_log):
        root = make_jdl("root", task_id=1, outputs=["root.dne"])
        a    = make_jdl("a",    task_id=2, inputs=["root.dne"])
        b    = make_jdl("b",    task_id=3, exit_code=1, inputs=["root.dne"])
        c    = make_jdl("c",    task_id=4, inputs=["root.dne"])
        assert run_execute("--jdl", str(root), str(a), str(b), str(c), log_file=htflow_log) == 1
        # other leaves still ran (all three leaves are attempted regardless of b's failure)
        order = exec_order(exec_log)
        assert 1 in order            # root ran
        assert len(order) == 4       # all four tasks executed (root + 3 leaves)

    def test_root_fails(self, make_jdl, htflow_log, exec_log):
        root = make_jdl("root", task_id=1, exit_code=1, outputs=["root.dne"])
        a    = make_jdl("a",    task_id=2, inputs=["root.dne"])
        b    = make_jdl("b",    task_id=3, inputs=["root.dne"])
        c    = make_jdl("c",    task_id=4, inputs=["root.dne"])
        assert run_execute("--jdl", str(root), str(a), str(b), str(c), log_file=htflow_log) == 1
        # leaves were orphaned and never ran
        order = exec_order(exec_log)
        assert order == [1]


# ---------------------------------------------------------------------------
# Recovery: resume from a prior-run state file
# ---------------------------------------------------------------------------

class TestRecover:
    def _write_state(self, tmp_path, *jdl_paths):
        """Pre-populate flowman/manual.state as if the given JDLs already completed."""
        flowman = tmp_path / "flowman"
        flowman.mkdir(exist_ok=True)
        lines = "".join(
            f"*** FINISHED {1_000_000 + i}.0 {jdl}\n"
            for i, jdl in enumerate(jdl_paths)
        )
        (flowman / "manual.state").write_text(lines)

    def test_skips_completed_root(self, make_jdl, htflow_log, exec_log, tmp_path):
        """Root already in state file: only the downstream node executes."""
        a = make_jdl("a", task_id=1, outputs=["a.dne"])
        b = make_jdl("b", task_id=2, inputs=["a.dne"])
        self._write_state(tmp_path, a)

        assert run_execute("--jdl", str(a), str(b), log_file=htflow_log) == 0
        assert exec_order(exec_log) == [2]

    def test_skips_chain_prefix(self, make_jdl, htflow_log, exec_log, tmp_path):
        """First two nodes in state file: only the last node executes."""
        a = make_jdl("a", task_id=1, outputs=["a.dne"])
        b = make_jdl("b", task_id=2, inputs=["a.dne"], outputs=["b.dne"])
        c = make_jdl("c", task_id=3, inputs=["b.dne"])
        self._write_state(tmp_path, a, b)

        assert run_execute("--jdl", str(a), str(b), str(c), log_file=htflow_log) == 0
        assert exec_order(exec_log) == [3]

    def test_all_complete_exits_success(self, make_jdl, htflow_log, exec_log, tmp_path):
        """All nodes in state file: nothing executes and the run exits 0."""
        a = make_jdl("a", task_id=1, outputs=["a.dne"])
        b = make_jdl("b", task_id=2, inputs=["a.dne"])
        self._write_state(tmp_path, a, b)

        assert run_execute("--jdl", str(a), str(b), log_file=htflow_log) == 0
        assert exec_order(exec_log) == []


# ---------------------------------------------------------------------------
# Lock contention: another engine holds the lock
# ---------------------------------------------------------------------------

class TestExecuteLocked:
    def test_locked_exits_engine_active(self, make_jdl, htflow_log, tmp_path):
        """execute exits 75 when another engine already holds the flowman lock."""
        a = make_jdl("a", task_id=1)
        flowman = tmp_path / "flowman"
        flowman.mkdir()
        lock_file = flowman / "flowman.lock"
        lock_file.touch()
        fp = open(lock_file, "w")
        lock_exclusive_nonblocking(fp)
        try:
            assert run_execute("--jdl", str(a), log_file=htflow_log) == 75
        finally:
            unlock(fp)
            fp.close()


# ---------------------------------------------------------------------------
# --relative-to-source: task execution directory
# ---------------------------------------------------------------------------

class TestExecuteRelativeToSource:
    def _make_jdl_in_subdir(self, subdir, task_script):
        subdir.mkdir()
        jdl = subdir / "a.sub"
        jdl.write_text(
            f"executable = {sys.executable}\n"
            f"arguments = {task_script} --id 1 --log exec.log --exit-code 0\n"
            "queue\n"
        )
        return jdl

    def test_default_runs_from_htflow_cwd(self, tmp_path, task_script, htflow_log):
        subdir = tmp_path / "sub"
        jdl = self._make_jdl_in_subdir(subdir, task_script)

        assert run_execute("--jdl", str(jdl), log_file=htflow_log) == 0
        assert (tmp_path / "exec.log").exists()
        assert not (subdir / "exec.log").exists()

    def test_flag_runs_from_jdl_directory(self, tmp_path, task_script, htflow_log):
        subdir = tmp_path / "sub"
        jdl = self._make_jdl_in_subdir(subdir, task_script)

        assert run_execute("--relative-to-source", "--jdl", str(jdl), log_file=htflow_log) == 0
        assert (subdir / "exec.log").exists()
        assert not (tmp_path / "exec.log").exists()


# ---------------------------------------------------------------------------
# --resolve-from: never changes the task's execution directory
# ---------------------------------------------------------------------------

class TestExecuteResolveFrom:
    def _make_jdl_in_subdir(self, subdir, task_script):
        subdir.mkdir()
        jdl = subdir / "a.sub"
        jdl.write_text(
            f"executable = {sys.executable}\n"
            f"arguments = {task_script} --id 1 --log exec.log --exit-code 0\n"
            "queue\n"
        )
        return jdl

    def test_flag_still_runs_from_htflow_cwd(self, tmp_path, task_script, htflow_log):
        """--resolve-from only rewrites transfer file entries; it must never chdir,
        so the task still inherits HTFlow's own cwd exactly like the default case."""
        subdir = tmp_path / "sub"
        jdl = self._make_jdl_in_subdir(subdir, task_script)
        target = tmp_path / "target"
        target.mkdir()

        assert run_execute("--resolve-from", str(target), "--jdl", str(jdl), log_file=htflow_log) == 0
        assert (tmp_path / "exec.log").exists()
        assert not (subdir / "exec.log").exists()
        assert not (target / "exec.log").exists()


# ---------------------------------------------------------------------------
# --max-active-nodes: CLI-level behavior
# ---------------------------------------------------------------------------

class TestExecuteMaxActiveNodes:
    def _make_independent_roots(self, make_jdl, n):
        return [make_jdl(chr(ord("a") + i), task_id=i + 1) for i in range(n)]

    def test_default_runs_every_independent_root(self, make_jdl, htflow_log, exec_log):
        roots = self._make_independent_roots(make_jdl, 5)
        assert run_execute("--jdl", *[str(r) for r in roots], log_file=htflow_log) == 0
        assert sorted(exec_order(exec_log)) == [1, 2, 3, 4, 5]

    def test_limit_below_ready_count_still_completes(self, make_jdl, htflow_log, exec_log):
        """A cap smaller than the number of independent ready nodes just spreads
        their execution across more Execute()/Update() cycles -- everything
        still eventually runs and the workflow still succeeds."""
        roots = self._make_independent_roots(make_jdl, 5)
        assert run_execute("--jdl", *[str(r) for r in roots], "--max-active-nodes", "2", log_file=htflow_log) == 0
        assert sorted(exec_order(exec_log)) == [1, 2, 3, 4, 5]

    def test_limit_below_ready_count_logs_deferral(self, make_jdl, htflow_log):
        roots = self._make_independent_roots(make_jdl, 5)
        run_execute("--jdl", *[str(r) for r in roots], "--max-active-nodes", "2", log_file=htflow_log)
        assert "Max limit of active nodes 2 reached" in htflow_log.read_text()

    @pytest.mark.parametrize("value", ["-2", "-100"])
    def test_invalid_value_exits_2(self, make_jdl, htflow_log, value):
        a = make_jdl("a", task_id=1)
        assert run_execute("--jdl", str(a), "--max-active-nodes", value, log_file=htflow_log) == 2


# ---------------------------------------------------------------------------
# --max-active-nodes: precise per-cycle capping (ManualEngine, direct)
# ---------------------------------------------------------------------------
#
# These bypass the full Terminate()-driven poll loop and call Bootstrap() +
# a single Execute() directly -- run_execute() can't safely exercise
# max_active_nodes=0 (nothing would ever run, so Terminate() would never
# return and the CLI loop would hang forever). Checking active_nodes/
# ready_nodes after one Execute() call is also a far more precise way to
# confirm the cap itself than inferring it from eventual end-to-end success.

class TestManualEngineMaxActiveNodesCap:
    def _bootstrap_and_execute_once(self, make_jdl, limit):
        jdls = [str(make_jdl(chr(ord("a") + i), task_id=i + 1)) for i in range(5)]
        config = ExecutionConfig(max_active_nodes=limit)
        dag = HTCondorDataFlow(files=jdls, config=config).generate()
        engine = ManualEngine(dag, config=config)
        try:
            engine.Bootstrap()
            engine.Execute()
            return len(dag.internal.active_nodes), len(dag.internal.ready_nodes)
        finally:
            engine.Cleanup()

    def test_limit_caps_active_nodes_this_cycle(self, make_jdl):
        active, ready = self._bootstrap_and_execute_once(make_jdl, 2)
        assert active == 2
        assert ready == 3

    def test_unlimited_starts_every_ready_node(self, make_jdl):
        active, ready = self._bootstrap_and_execute_once(make_jdl, -1)
        assert active == 5
        assert ready == 0

    def test_zero_starts_nothing(self, make_jdl):
        active, ready = self._bootstrap_and_execute_once(make_jdl, 0)
        assert active == 0
        assert ready == 5


# ---------------------------------------------------------------------------
# _split_arguments(): shlex.split()'s posix mode must match the platform
# ---------------------------------------------------------------------------
#
# shlex.split()'s default posix=True treats backslash as an escape character
# -- wrong for a Windows-style path/argument, which should pass through
# unmangled. _split_arguments(windows=...) exercises both branches directly
# rather than requiring an actual Windows runner or monkeypatching os.name
# (which pathlib itself also consults, so patching it process-wide has
# unrelated side effects on any Path() construction in the same test).

class TestSplitArguments:
    def test_windows_path_argument_preserves_backslashes(self):
        cmd = manual_engine_module._split_arguments(r"C:\Users\foo\bar.txt", windows=True)
        assert cmd == [r"C:\Users\foo\bar.txt"]

    def test_posix_argument_still_processes_backslash_escapes(self):
        """Unchanged existing (POSIX) behavior: shlex's posix=True mode still
        treats a backslash as an escape character, e.g. joining an
        escaped space into a single token."""
        cmd = manual_engine_module._split_arguments(r"foo\ bar", windows=False)
        assert cmd == ["foo bar"]


# ---------------------------------------------------------------------------
# Optional 'arguments': a --dir-discovered flow, one node of which is
# nothing but an executable
# ---------------------------------------------------------------------------
#
# expand() raises KeyError for a key the description doesn't contain, so a
# JDL with no 'arguments' line used to fail the node instead of running it.

@pytest.fixture
def bare_executable(tmp_path):
    """An executable taking no arguments at all, which leaves a marker behind.

    Windows has no shebang-line interpretation, so it gets a .bat rather than
    the POSIX shell script ('break > file' being the batch idiom for creating
    an empty file)."""
    marker = tmp_path / "bare.ran"
    if os.name == "nt":
        script = tmp_path / "bare.bat"
        script.write_text(f'@echo off\r\nbreak > "{marker}"\r\n')
    else:
        script = tmp_path / "bare.sh"
        script.write_text(f"#!/bin/sh\n: > '{marker}'\n")
        script.chmod(0o755)
    return script, marker


class TestExecuteDirectoryFlowNoArguments:
    @pytest.fixture
    def flow_dir(self, tmp_path, task_script, bare_executable):
        """A directory containing nothing but the three JDLs of a linear flow:
        root -> bare -> leaf. Only the middle node omits 'arguments'."""
        script, _ = bare_executable
        d = tmp_path / "flow"
        d.mkdir()
        (d / "root.sub").write_text(
            f"executable = {sys.executable}\n"
            f"arguments = {task_script} --id 1 --log exec.log --exit-code 0\n"
            "transfer_output_files = root.dne\n"
            "queue\n"
        )
        (d / "bare.sub").write_text(
            f"executable = {script}\n"
            "transfer_input_files = root.dne\n"
            "transfer_output_files = bare.dne\n"
            "queue\n"
        )
        (d / "leaf.sub").write_text(
            f"executable = {sys.executable}\n"
            f"arguments = {task_script} --id 3 --log exec.log --exit-code 0\n"
            "transfer_input_files = bare.dne\n"
            "queue\n"
        )
        return d

    def test_all_success(self, flow_dir, htflow_log):
        assert run_execute("--dir", str(flow_dir), log_file=htflow_log) == 0

    def test_argument_less_node_actually_ran(self, flow_dir, bare_executable, htflow_log):
        _, marker = bare_executable
        run_execute("--dir", str(flow_dir), log_file=htflow_log)
        assert marker.exists()

    def test_ordering(self, flow_dir, htflow_log, exec_log):
        """The argument-less node still ordered the flow -- id 3 only runs
        because the node between it and id 1 succeeded."""
        run_execute("--dir", str(flow_dir), log_file=htflow_log)
        assert exec_order(exec_log) == [1, 3]

    def test_executable_launched_without_arguments(self, flow_dir, bare_executable, htflow_log):
        """No 'arguments' means no argv tail -- not an empty-string argument."""
        script, _ = bare_executable
        with patch.object(manual_engine_module.subprocess, "Popen") as popen:
            popen.return_value.poll.return_value = 0
            popen.return_value.returncode = 0
            run_execute("--dir", str(flow_dir), log_file=htflow_log)
        assert [str(script)] in [list(call.args[0]) for call in popen.call_args_list]


# ---------------------------------------------------------------------------
# condor_starter launch path: pieces testable without HTCondor installed
# ---------------------------------------------------------------------------
#
# The real end-to-end counterparts live in test_manual_starter.py.
# conftest.py replaces _find_starter() and _running_as_root() for every test
# here, so keep references to the real ones from before that patch applies.

_REAL_FIND_STARTER = manual_engine_module._find_starter
_REAL_RUNNING_AS_ROOT = manual_engine_module._running_as_root


class TestFindStarter:
    @pytest.fixture
    def which(self, monkeypatch):
        """Pretend exactly the named tools are on PATH"""
        def _set(*found):
            monkeypatch.setattr(manual_engine_module.shutil, "which",
                                lambda name: f"/fake/bin/{name}" if name in found else None)
        return _set

    @pytest.fixture
    def param(self, monkeypatch):
        """Fake the whole HTCondor configuration"""
        def _set(**settings):
            monkeypatch.setattr(manual_engine_module.htcondor2, "param", settings)
        return _set

    @pytest.fixture
    def starter(self, tmp_path):
        path = tmp_path / "condor_starter"
        path.write_text("")
        path.chmod(0o755)
        return path

    def test_found(self, which, param, starter):
        which("condor_submit")
        param(STARTER=str(starter))
        assert _REAL_FIND_STARTER() == starter

    def test_no_condor_submit(self, which, param, starter):
        which()
        param(STARTER=str(starter))
        assert _REAL_FIND_STARTER() is None

    def test_starter_not_defined(self, which, param):
        which("condor_submit")
        param()
        assert _REAL_FIND_STARTER() is None

    def test_starter_missing(self, which, param, tmp_path):
        which("condor_submit")
        param(STARTER=str(tmp_path / "condor_starter"))
        assert _REAL_FIND_STARTER() is None

    @pytest.mark.skipif(os.name == "nt", reason="POSIX execute permission")
    def test_starter_not_executable(self, which, param, starter):
        which("condor_submit")
        starter.chmod(0o644)
        param(STARTER=str(starter))
        assert _REAL_FIND_STARTER() is None

    def test_config_val(self, param):
        param(STARTER="/sbin/condor_starter")
        assert manual_engine_module._config_val("STARTER") == "/sbin/condor_starter"
        assert manual_engine_module._config_val("ALLOW_ADMINISTRATOR") is None

    @pytest.mark.skipif(os.name == "nt", reason="No uids on Windows")
    @pytest.mark.parametrize("uid, root", [(0, True), (501, False)])
    def test_running_as_root(self, monkeypatch, uid, root):
        monkeypatch.setattr(manual_engine_module.os, "getuid", lambda: uid)
        assert _REAL_RUNNING_AS_ROOT() is root


class TestStarterEnv:
    """_starter_env(): what makes a starter accept DC_OFF_FAST from htflow"""

    @pytest.fixture
    def env(self, monkeypatch):
        """Run _starter_env() with the installation's ALLOW_ADMINISTRATOR and
        the current user name faked"""
        def _env(*, allow_administrator, user):
            monkeypatch.setattr(manual_engine_module, "_config_val",
                                lambda name: allow_administrator if name == "ALLOW_ADMINISTRATOR" else None)
            monkeypatch.setattr(manual_engine_module, "_os_user", lambda: user)
            return manual_engine_module._starter_env()
        return _env

    def test_own_loopback_command_port(self, env):
        e = env(allow_administrator=None, user="alice")
        assert e["_CONDOR_USE_SHARED_PORT"] == "false"
        assert e["_CONDOR_NETWORK_INTERFACE"] == "127.0.0.1"
        assert e["_CONDOR_BIND_ALL_INTERFACES"] == "false"

    def test_admin_commands_need_os_authentication(self, env):
        e = env(allow_administrator=None, user="alice")
        assert e["_CONDOR_SEC_ADMINISTRATOR_AUTHENTICATION"] == "REQUIRED"
        assert e["_CONDOR_SEC_ADMINISTRATOR_AUTHENTICATION_METHODS"] == ("NTSSPI" if os.name == "nt" else "FS")

    def test_user_added_to_existing_administrators(self, env):
        e = env(allow_administrator="condor@*, root@*", user="alice")
        assert e["_CONDOR_ALLOW_ADMINISTRATOR"] == "condor@*, root@*, alice@*"

    def test_user_alone_without_existing_administrators(self, env):
        e = env(allow_administrator=None, user="alice")
        assert e["_CONDOR_ALLOW_ADMINISTRATOR"] == "alice@*"

    @pytest.mark.parametrize("user", ["Jane Doe", "a,b", None])
    def test_unlistable_user_not_added(self, env, user, caplog):
        caplog.set_level(logging.WARNING, logger=manual_engine_module.__name__)
        e = env(allow_administrator="condor@*", user=user)
        assert e["_CONDOR_ALLOW_ADMINISTRATOR"] == "condor@*"
        assert "Cannot authorize user" in caplog.text

    @pytest.mark.skipif(os.name == "nt", reason="POSIX account lookup")
    def test_user_is_the_real_account_not_the_environments(self, monkeypatch):
        """FS authentication proves the uid's account, whatever $USER says"""
        import pwd
        for name in ("LOGNAME", "USER", "LNAME", "USERNAME"):
            monkeypatch.setenv(name, "someone_else")
        assert manual_engine_module._os_user() == pwd.getpwuid(os.geteuid()).pw_name

    @pytest.mark.skipif(os.name == "nt", reason="POSIX account lookup")
    def test_account_without_a_name(self, monkeypatch):
        import pwd

        def getpwuid(uid):
            raise KeyError(uid)
        monkeypatch.setattr(pwd, "getpwuid", getpwuid)
        assert manual_engine_module._os_user() is None


class TestStartOffFast:
    """_start_off_fast(): DC_OFF_FAST is sent from a child process, so every
    starter's command can be in flight at once and a hung one killed"""

    @pytest.fixture
    def stub_bindings(self, tmp_path, monkeypatch):
        """Stub htcondor2/classad2 for the child, recording what it sends
        (and the client configuration it sent it with) to a file"""
        stubs = tmp_path / "stubs"
        stubs.mkdir()
        (stubs / "classad2.py").write_text("class ClassAd(dict):\n    pass\n")
        (stubs / "htcondor2.py").write_text(
            "import json, os\n"
            "class DaemonCommand:\n"
            "    OffFast = 'OffFast'\n"
            "def send_command(ad, command):\n"
            "    if os.environ.get('STUB_FAIL'):\n"
            "        raise RuntimeError('Unable to connect to the remote daemon.')\n"
            "    with open(os.environ['STUB_SENT'], 'w') as f:\n"
            "        json.dump({'ad': dict(ad), 'command': command,\n"
            "                   'methods': os.environ.get('_CONDOR_SEC_CLIENT_AUTHENTICATION_METHODS')}, f)\n"
        )
        record = tmp_path / "sent.json"
        monkeypatch.setenv("PYTHONPATH", str(stubs))
        monkeypatch.setenv("STUB_SENT", str(record))
        return record

    @pytest.fixture
    def node_dir(self, tmp_path):
        d = tmp_path / "flowman" / "nodes" / "0"
        d.mkdir(parents=True)
        return d

    def test_sends_off_fast_to_address(self, stub_bindings, node_dir):
        sender = manual_engine_module._start_off_fast("<127.0.0.1:9618>", node_dir)
        assert sender.wait(timeout=60) == 0
        sent = json.loads(stub_bindings.read_text())
        assert sent["ad"] == {"MyType": "Generic", "MyAddress": "<127.0.0.1:9618>"}
        assert sent["command"] == "OffFast"
        assert sent["methods"] == ("NTSSPI" if os.name == "nt" else "FS")

    def test_failure_exits_nonzero_and_logs(self, stub_bindings, node_dir, monkeypatch):
        monkeypatch.setenv("STUB_FAIL", "1")
        sender = manual_engine_module._start_off_fast("<127.0.0.1:9618>", node_dir)
        assert sender.wait(timeout=60) != 0
        assert "Unable to connect" in (node_dir / "off_fast.log").read_text()

    def test_not_shadowed_by_workflow_directory(self, stub_bindings, node_dir, tmp_path):
        """`-c` puts the working directory first on sys.path: a workflow's
        own htcondor2.py mustn't be imported in place of the real one"""
        (tmp_path / "htcondor2.py").write_text("raise ImportError('shadowed by the workflow directory')\n")
        sender = manual_engine_module._start_off_fast("<127.0.0.1:9618>", node_dir)
        assert sender.wait(timeout=60) == 0, (node_dir / "off_fast.log").read_text()

    def test_parent_configuration_untouched(self, stub_bindings, node_dir, monkeypatch):
        """Only the child authenticates differently"""
        param = {"SEC_CLIENT_AUTHENTICATION_METHODS": "IDTOKENS"}
        monkeypatch.setattr(manual_engine_module.htcondor2, "param", param)
        manual_engine_module._start_off_fast("<127.0.0.1:9618>", node_dir).wait(timeout=60)
        assert param == {"SEC_CLIENT_AUTHENTICATION_METHODS": "IDTOKENS"}

    def test_relative_pythonpath_still_found(self, stub_bindings, node_dir, tmp_path, monkeypatch):
        """The child runs in node_dir, not where htflow does"""
        monkeypatch.setenv("PYTHONPATH", os.pathsep.join(["stubs", ""]))
        sender = manual_engine_module._start_off_fast("<127.0.0.1:9618>", node_dir)
        assert sender.wait(timeout=60) == 0, (node_dir / "off_fast.log").read_text()

    def test_relative_condor_config_made_absolute(self, tmp_path, monkeypatch):
        (tmp_path / "my_config").write_text("")
        monkeypatch.setenv("CONDOR_CONFIG", "my_config")
        assert manual_engine_module._off_fast_env()["CONDOR_CONFIG"] == os.path.abspath("my_config")

    def test_condor_config_keyword_kept(self, monkeypatch):
        monkeypatch.setenv("CONDOR_CONFIG", "ONLY_ENV")
        assert manual_engine_module._off_fast_env()["CONDOR_CONFIG"] == "ONLY_ENV"

    def test_isolated_from_terminal_interrupts(self, node_dir):
        """A second Ctrl+C during cleanup mustn't kill the command in flight"""
        with patch.object(manual_engine_module.subprocess, "Popen") as popen:
            manual_engine_module._start_off_fast("<127.0.0.1:9618>", node_dir)
        kwargs = popen.call_args.kwargs
        if os.name == "nt":
            assert kwargs["creationflags"] & subprocess.CREATE_NEW_PROCESS_GROUP
        else:
            assert kwargs["preexec_fn"] is os.setpgrp
            assert "start_new_session" not in kwargs
        assert kwargs["stdin"] is subprocess.DEVNULL


class TestDumpJobAd:
    """_dump_job_ad() with condor_submit mocked out. -dump writes a blank
    line, then the cluster ad plus proc 0's attributes; each later proc is
    another blank line plus only that proc's own attributes."""

    class _FakeSubmit:
        """Stand-in for the condor_submit -dump process: writes text to its
        output file and exits with returncode -- or, if hang, never exits
        until killed"""

        def __init__(self, cmd, *, text="", returncode=0, hang=False):
            self.cmd = cmd
            self.text = text
            self.returncode = None
            self._exit_code = returncode
            self.hang = hang
            self.killed = False

        def communicate(self, timeout=None):
            if self.hang and not self.killed:
                raise subprocess.TimeoutExpired(self.cmd, timeout)
            if not self.killed:
                Path(self.cmd[2]).write_text(self.text)
            self.returncode = -9 if self.killed else self._exit_code
            return "", "" if self.returncode == 0 else "bad JDL"

        def kill(self):
            self.killed = True

    @pytest.fixture(autouse=True)
    def jdl(self, tmp_path):
        """The JDL every test here dumps"""
        path = tmp_path / "a.jdl"
        path.write_text("executable = /bin/true\nqueue\n")
        return path

    def _run_dump(self, tmp_path, *, abort=None, **fake):
        """Run _dump_job_ad() against a fake condor_submit -dump; returns
        the fake process and the job ad path"""
        job_ad = tmp_path / "job.ad"
        procs = []

        def popen(cmd, **kwargs):
            procs.append(self._FakeSubmit(cmd, **fake))
            return procs[-1]

        with patch.object(manual_engine_module.subprocess, "Popen", side_effect=popen):
            manual_engine_module._dump_job_ad(tmp_path / "a.jdl", tmp_path, job_ad, 7, abort)

        return procs[0], job_ad

    def _dump(self, tmp_path, text):
        """Run _dump_job_ad() against a condor_submit -dump that writes text"""
        _, job_ad = self._run_dump(tmp_path, text=text)
        return classad2.parseOne(job_ad.read_text())

    def test_single_job(self, tmp_path):
        ad = self._dump(tmp_path, "\nCmd = \"/dumped\"\nClusterId = 1\nProcId = 0\n")
        assert ad.get("Cmd") == "/dumped"
        assert ad.get("ProcId") == 0
        assert str(ad.get("StarterUserLog")) == "UserLog"

    def test_later_procs_dropped(self, tmp_path):
        ad = self._dump(tmp_path, "\nCmd = \"/dumped\"\nArgs = \"0\"\nProcId = 0\n"
                                  "\nArgs = \"1\"\nProcId = 1\n\nArgs = \"2\"\nProcId = 2\n")
        assert ad.get("Cmd") == "/dumped"
        assert ad.get("Args") == "0"
        assert ad.get("ProcId") == 0

    def test_no_jobs_queued(self, tmp_path):
        with pytest.raises(RuntimeError, match="wrote no job ad"):
            self._dump(tmp_path, "")

    def test_leading_blank_lines_stripped(self, tmp_path, monkeypatch):
        """-dump starts with a blank line, which older classad2 bindings
        (e.g. 25.0's) can't parse: parseNext must never be handed one"""
        real_parse_next = classad2.parseNext

        def strict_parse_next(text):
            # As 25.0's parseNext: a leading blank line is a parse error
            if text[:1].isspace():
                raise ValueError("Unable to parse input stream into a ClassAd.")
            return real_parse_next(text)
        monkeypatch.setattr(manual_engine_module.classad2, "parseNext", strict_parse_next)

        ad = self._dump(tmp_path, "\n\nCmd = \"/dumped\"\nProcId = 0\n\nProcId = 1\n")
        assert ad.get("Cmd") == "/dumped"
        assert ad.get("ProcId") == 0

    def test_blank_dump_means_no_jobs(self, tmp_path):
        with pytest.raises(RuntimeError, match="wrote no job ad"):
            self._dump(tmp_path, "\n\n")

    def test_nonzero_exit(self, tmp_path):
        with pytest.raises(RuntimeError, match="exited with code 1: bad JDL"):
            self._run_dump(tmp_path, returncode=1)

    def test_killed_once_aborted(self, tmp_path):
        """An interrupt doesn't wait for a running condor_submit"""
        aborted = iter([False, True])
        procs = []

        def popen(cmd, **kwargs):
            procs.append(self._FakeSubmit(cmd, hang=True))
            return procs[-1]

        with patch.object(manual_engine_module.subprocess, "Popen", side_effect=popen):
            with pytest.raises(RuntimeError, match="interrupted"):
                manual_engine_module._dump_job_ad(tmp_path / "a.jdl", tmp_path, tmp_path / "job.ad", 7,
                                                  lambda: next(aborted))
        assert procs[0].killed

    @pytest.mark.parametrize("universe", [5, 10, 12])
    def test_supported_universe_kept(self, tmp_path, monkeypatch, universe):
        monkeypatch.setattr(manual_engine_module, "_os_user", lambda: "alice")
        ad = self._dump(tmp_path, f"\nCmd = \"/dumped\"\nJobUniverse = {universe}\n")
        assert ad.get("JobUniverse") == universe

    def test_scheduler_universe_runs_as_local(self, tmp_path, monkeypatch):
        monkeypatch.setattr(manual_engine_module, "_os_user", lambda: "alice")
        ad = self._dump(tmp_path, "\nCmd = \"/dumped\"\nJobUniverse = 7\n")
        assert ad.get("JobUniverse") == 12

    @pytest.mark.parametrize("universe", [9, 11, 13])
    def test_unsupported_universe_rejected(self, tmp_path, universe):
        with pytest.raises(RuntimeError, match=f"universe {universe} .*--no-condor-starter"):
            self._dump(tmp_path, f"\nCmd = \"/dumped\"\nJobUniverse = {universe}\n")

    @pytest.mark.parametrize("universe, expected", [(5, None), (7, "alice@DOM"), (12, "alice@DOM")])
    def test_windows_local_job_names_its_account(self, tmp_path, monkeypatch, universe, expected):
        """A starter on Windows can't run a local universe job without one"""
        monkeypatch.setattr(manual_engine_module, "_os_user", lambda: "alice")
        monkeypatch.setattr(manual_engine_module, "_ON_WINDOWS", True)
        ad = self._dump(tmp_path, f"\nCmd = \"/dumped\"\nJobUniverse = {universe}\nNTDomain = \"DOM\"\n")
        assert ad.get("User") == expected

    @pytest.fixture
    def on_path(self, tmp_path, monkeypatch):
        """Put an executable `tool` on PATH; returns its path"""
        tool = tmp_path / "bin" / "tool"
        tool.parent.mkdir()
        tool.write_text("")
        monkeypatch.setattr(manual_engine_module.shutil, "which", lambda name: str(tool) if name == "tool" else None)
        return tool

    def _dumped_cmd(self, tmp_path, cmd, extra=""):
        """The Cmd left in the job ad when condor_submit wrote cmd"""
        ad = classad2.ClassAd({"Cmd": str(cmd)}).printOld()
        return self._dump(tmp_path, f"\n{ad}{extra}").get("Cmd")

    def test_missing_executable_found_on_path(self, tmp_path, on_path):
        """condor_submit makes a bare name a path in the working directory"""
        assert self._dumped_cmd(tmp_path, tmp_path / "tool") == str(on_path)

    def test_bare_cmd_found_on_path(self, tmp_path, on_path):
        """...but leaves it bare given transfer_executable = false"""
        assert self._dumped_cmd(tmp_path, "tool") == str(on_path)

    @pytest.mark.parametrize("bare", [True, False])
    def test_existing_executable_wins(self, tmp_path, on_path, bare):
        tool = tmp_path / "tool"
        tool.write_text("")
        cmd = "tool" if bare else str(tool)
        assert self._dumped_cmd(tmp_path, cmd) == cmd

    def test_bare_cmd_looked_for_in_node_directory(self, tmp_path, on_path, monkeypatch):
        """...rather than in htflow's own, which --relative-to-source makes another"""
        elsewhere = tmp_path / "elsewhere"
        elsewhere.mkdir()
        (elsewhere / "tool").write_text("")
        monkeypatch.chdir(elsewhere)
        assert self._dumped_cmd(tmp_path, "tool") == str(on_path)

    def test_windows_path_kept(self, tmp_path, on_path):
        """Old ClassAd format doesn't escape backslashes"""
        cmd = r"C:\new\missing.exe"
        assert self._dumped_cmd(tmp_path, cmd) == cmd

    def test_executable_found_nowhere_left_alone(self, tmp_path, on_path):
        assert self._dumped_cmd(tmp_path, tmp_path / "missing") == str(tmp_path / "missing")

    @pytest.mark.parametrize("attr", ["WantContainer = true", "WantDocker = true", "ContainerImage = \"x.sif\"",
                                      "DockerImage = \"x\""])
    def test_container_executable_left_alone(self, tmp_path, on_path, attr):
        """It may name a program inside the image"""
        assert self._dumped_cmd(tmp_path, "/dir/tool", f"{attr}\n") == "/dir/tool"

    def _appended(self, tmp_path, jdl, commands):
        """The getenv line condor_submit is told to append to a JDL, if any"""
        jdl.write_text(f"executable = /bin/true\n{commands}\nqueue\n")
        proc, _ = self._run_dump(tmp_path, text="\nCmd = \"/dumped\"\n")
        assert proc.cmd[-1] == str(jdl)
        lines = [line for flag, line in zip(proc.cmd, proc.cmd[1:]) if flag == "-append"]
        assert lines[:2] == ["ClusterId = 7", "Cluster = 7"]
        return lines[2] if len(lines) > 2 else None

    def test_own_cluster_id(self, tmp_path):
        """-dump itself numbers every JDL's job cluster 1"""
        assert self._dump(tmp_path, "\nCmd = \"/dumped\"\nClusterId = 1\n").get("ClusterId") == 7

    def test_environment_carried_by_default(self, tmp_path, jdl):
        names = self._appended(tmp_path, jdl, "").partition("=")[2].strip().split(",")
        assert {"CONDOR_CONFIG", "_CONDOR_*", "PATH", "PYTHONPATH", "TZ", "HOME", "USER", "LANG", "LC_ALL",
                "ASAN_OPTIONS", "LSAN_OPTIONS"} == set(names)

    def test_empty_getenv_same_as_none(self, tmp_path, jdl):
        """Real bindings' expand() raises KeyError for an empty value"""
        assert self._appended(tmp_path, jdl, "getenv =") == f"getenv = {manual_engine_module.SHARED_ENVIRONMENT_GETENV}"

    @pytest.mark.parametrize("key", ["getenv", "get_env"])
    def test_own_getenv_list_added_to(self, tmp_path, jdl, key):
        line = self._appended(tmp_path, jdl, f"{key} = FOO, BAR* !PATH")
        assert line == f"getenv = {manual_engine_module.SHARED_ENVIRONMENT_GETENV},FOO,BAR*,!PATH"

    @pytest.mark.parametrize("commands", [
        "getenv = true", "getenv = False", "getenv = !SECRET", "getenv = !SECRET, !OTHER*",
        "container_image = x.sif", "docker_image = alpine", "universe = docker", "universe = Container",
    ])
    def test_getenv_left_alone(self, tmp_path, jdl, commands):
        assert self._appended(tmp_path, jdl, commands) is None

    def test_killed_after_timeout(self, tmp_path, monkeypatch):
        monkeypatch.setattr(manual_engine_module, "DUMP_TIMEOUT", 0)
        procs = []

        def popen(cmd, **kwargs):
            procs.append(self._FakeSubmit(cmd, hang=True))
            return procs[-1]

        with patch.object(manual_engine_module.subprocess, "Popen", side_effect=popen):
            with pytest.raises(RuntimeError, match="did not finish within 0 seconds"):
                manual_engine_module._dump_job_ad(tmp_path / "a.jdl", tmp_path, tmp_path / "job.ad", 7)
        assert procs[0].killed


class TestJobResult:
    def _result(self, tmp_path, text):
        path = tmp_path / "result.ad"
        path.write_text(text)
        return manual_engine_module._job_result(path)

    def test_success(self, tmp_path):
        assert self._result(tmp_path, "ExitBySignal = false\nExitCode = 0\n") is None

    def test_nonzero_exit(self, tmp_path):
        assert self._result(tmp_path, "ExitBySignal = false\nExitCode = 3\n") == "Exited with code 3"

    def test_signal(self, tmp_path):
        assert self._result(tmp_path, "ExitBySignal = true\nExitSignal = 9\n") == "Died on signal 9"

    def test_no_exit_status(self, tmp_path):
        assert "no job exit status" in self._result(tmp_path, "JobPid = 1234\n")

    def test_missing_result(self, tmp_path):
        assert "did not run" in manual_engine_module._job_result(tmp_path / "result.ad")

    def test_last_appended_result_wins(self, tmp_path):
        text = "ExitBySignal = false\nExitCode = 3\nExitBySignal = false\nExitCode = 0\n"
        assert self._result(tmp_path, text) is None

    def test_unparsable_result(self, tmp_path, monkeypatch):
        """A malformed result.ad fails the node rather than raising out of Update()"""
        def parse(text):
            raise ValueError("Unable to parse input stream into a ClassAd.")
        monkeypatch.setattr(manual_engine_module.classad2, "parseOne", parse)
        assert "could not parse" in self._result(tmp_path, "ExitCode = \n")


class TestManualEngineStarterLaunch:
    """ManualEngine's starter path with condor_submit and condor_starter
    themselves mocked out: what gets launched and how its exit is judged."""

    @pytest.fixture
    def fake_starter(self, tmp_path, monkeypatch):
        starter = tmp_path / "condor_starter"
        monkeypatch.setattr(manual_engine_module, "_find_starter", lambda: starter)

        def dump(jdl, base, job_ad, cluster, abort=None):
            job_ad.write_text(f"Iwd = \"{base}\"\nStarterUserLog = UserLog\n")
        monkeypatch.setattr(manual_engine_module, "_dump_job_ad", dump)
        monkeypatch.setattr(manual_engine_module, "_starter_env", lambda: {"_CONDOR_FROM_STARTER_ENV": "1"})
        return starter

    @pytest.fixture
    def engine(self, make_jdl, fake_starter):
        dag = HTCondorDataFlow(files=[str(make_jdl("a", task_id=1))]).generate()
        engine = ManualEngine(dag)
        yield engine, dag, next(iter(dag))
        engine.ReleaseLock()

    def _run_once(self, engine, *, returncode):
        engine, dag, node = engine
        with patch.object(manual_engine_module.subprocess, "Popen") as popen:
            popen.return_value.poll.return_value = returncode
            popen.return_value.returncode = returncode
            engine.Bootstrap()
            engine.Execute()
            engine.Update()
        return popen, node

    def test_launch_command(self, engine, fake_starter, tmp_path):
        popen, node = self._run_once(engine, returncode=0)
        node_dir = (tmp_path / "flowman").resolve() / "nodes" / str(node.id)
        assert popen.call_args.args[0] == [
            str(fake_starter),
            "-job-input-ad", str(node_dir / "job.ad"),
            "-job-output-ad", str(node_dir / "result.ad"),
            "-job-cluster", str(node.id + 1),
            "-job-proc", "0",
        ]

    def test_starter_in_own_process_group(self, engine):
        """So a terminal's Ctrl+C reaches only htflow, whose Cleanup() then
        shuts the starter down, not the starter itself -- while it stays in
        htflow's session, never reading the terminal"""
        popen, _ = self._run_once(engine, returncode=0)
        kwargs = popen.call_args.kwargs
        if os.name == "nt":
            flags = kwargs["creationflags"]
            assert flags & subprocess.CREATE_NEW_PROCESS_GROUP
            assert flags & subprocess.CREATE_NO_WINDOW
        else:
            assert kwargs["preexec_fn"] is os.setpgrp
            assert "start_new_session" not in kwargs
        assert kwargs["stdin"] is subprocess.DEVNULL

    def test_starter_watches_htflow(self, engine):
        """The starter is told htflow is its parent -- by pid alone, with no
        command address it would send keepalives to -- so it shuts itself
        down once htflow is gone"""
        popen, _ = self._run_once(engine, returncode=0)
        env = popen.call_args.kwargs["env"]
        assert env["CONDOR_INHERIT"] == str(os.getpid())
        assert env["_CONDOR_PARENT_CHECK_INTERVAL"] == str(manual_engine_module.PARENT_CHECK_INTERVAL) == "5"
        assert env["_CONDOR_PARENT_CHECK_FIRST_INTERVAL"] == "1"

    def test_inherited_condor_inherit_replaced(self, engine, monkeypatch):
        """htflow itself running under a DaemonCore parent (e.g. as a job)
        mustn't hand its own parent's CONDOR_INHERIT to its starters"""
        monkeypatch.setenv("CONDOR_INHERIT", "1 <127.0.0.1:9618> 0")
        popen, _ = self._run_once(engine, returncode=0)
        assert popen.call_args.kwargs["env"]["CONDOR_INHERIT"] == str(os.getpid())

    def test_launch_environment(self, engine, tmp_path):
        popen, node = self._run_once(engine, returncode=0)
        workdir = (tmp_path / "flowman").resolve()
        env = popen.call_args.kwargs["env"]
        assert env["_CONDOR_EXECUTE"] == str(workdir / "execute")
        assert env["_CONDOR_STARTER_LOG"] == str(workdir / "nodes" / str(node.id) / "StarterLog")
        assert env["_CONDOR_STARTER_ADDRESS_FILE"] == str(workdir / "nodes" / str(node.id) / "starter.address")
        # Its procd's pipe lives under LOCK/RUN: per node, not the installation's
        assert env["_CONDOR_LOCK"] == str(workdir / "nodes" / str(node.id))
        assert env["_CONDOR_RUN"] == str(workdir / "nodes" / str(node.id))
        assert env["_CONDOR_FROM_STARTER_ENV"] == "1"
        assert (workdir / "execute").is_dir()

    def test_stale_address_removed_before_launch(self, engine, tmp_path):
        _, dag, node = engine
        node_dir = (tmp_path / "flowman").resolve() / "nodes" / str(node.id)
        node_dir.mkdir(parents=True)
        (node_dir / "starter.address").write_text("<127.0.0.1:1>\n")

        self._run_once(engine, returncode=0)
        assert not (node_dir / "starter.address").exists()

    def test_job_runs_from_htflow_cwd(self, engine, tmp_path):
        _, node = self._run_once(engine, returncode=0)
        job_ad = (tmp_path / "flowman").resolve() / "nodes" / str(node.id) / "job.ad"
        assert f"Iwd = \"{Path.cwd()}\"" in job_ad.read_text()

    def test_stale_result_removed_before_launch(self, engine, tmp_path):
        _, dag, node = engine
        node_dir = (tmp_path / "flowman").resolve() / "nodes" / str(node.id)
        node_dir.mkdir(parents=True)
        (node_dir / "result.ad").write_text("ExitBySignal = false\nExitCode = 0\n")

        self._run_once(engine, returncode=0)
        assert node.internal.IsFailed()
        assert "did not run" in node.internal.failure

    def test_nonzero_starter_exit_fails_node(self, engine):
        _, node = self._run_once(engine, returncode=1)
        assert node.internal.IsFailed()
        assert node.internal.failure.startswith("condor_starter exited with code 1")

    def test_dump_failure_fails_node(self, engine, monkeypatch):
        def dump(jdl, base, job_ad, cluster, abort=None):
            raise RuntimeError("condor_submit -dump exited with code 1: bad JDL")
        monkeypatch.setattr(manual_engine_module, "_dump_job_ad", dump)

        _, node = self._run_once(engine, returncode=0)
        assert node.internal.IsFailed()
        assert "bad JDL" in node.internal.failure

    def test_dump_aborts_on_interrupt_pending(self, engine, monkeypatch):
        """The dump is handed a check that turns true once an interrupt is
        pending, so it can stop instead of the interrupt waiting on it"""
        engine_, _, _ = engine
        seen = []

        def dump(jdl, base, job_ad, cluster, abort=None):
            seen.append(abort())
            engine_.interrupt_pending = True
            seen.append(abort())
            raise RuntimeError("condor_submit -dump interrupted")
        monkeypatch.setattr(manual_engine_module, "_dump_job_ad", dump)

        _, node = self._run_once(engine, returncode=0)
        assert seen == [False, True]
        assert node.internal.IsFailed()

    def _cleanup(self, engine, tmp_path, *, address=None, wait=None):
        """Launch the node (still running), have its starter write address
        (if given), then Cleanup(); return the mocked starter process"""
        engine_, dag, node = engine
        with patch.object(manual_engine_module.subprocess, "Popen") as popen:
            popen.return_value.poll.return_value = None
            if wait is not None:
                popen.return_value.wait.side_effect = wait
            engine_.Bootstrap()
            engine_.Execute()
            engine_.Update()
            if address is not None:
                node_dir = (tmp_path / "flowman").resolve() / "nodes" / str(node.id)
                (node_dir / "starter.address").write_text(f"{address}\n$CondorVersion: x $\n")
            engine_.Cleanup()
        return popen.return_value

    @pytest.fixture
    def sender(self):
        """The fake child process sending DC_OFF_FAST: exits 0 by default"""
        sender = unittest_mock.MagicMock()
        sender.wait.return_value = 0
        sender.stderr = None
        return sender

    @pytest.fixture
    def sent(self, monkeypatch, sender):
        """Addresses DC_OFF_FAST senders were started for"""
        calls = []

        def start(address, node_dir):
            calls.append(address)
            return sender
        monkeypatch.setattr(manual_engine_module, "_start_off_fast", start)
        return calls

    def test_cleanup_sends_off_fast(self, engine, tmp_path, sent, sender):
        proc = self._cleanup(engine, tmp_path, address="<127.0.0.1:4242>")
        assert sent == ["<127.0.0.1:4242>"]
        sender.wait.assert_called_once()
        proc.kill.assert_not_called()

    def test_cleanup_kills_without_address(self, engine, tmp_path, sent, monkeypatch):
        monkeypatch.setattr(manual_engine_module, "STARTER_ADDRESS_TIMEOUT", 0)
        proc = self._cleanup(engine, tmp_path)
        assert sent == []
        proc.kill.assert_called_once()

    def test_cleanup_kills_when_sender_cannot_start(self, engine, tmp_path, monkeypatch):
        def fail(address, node_dir):
            raise OSError("cannot execute python")
        monkeypatch.setattr(manual_engine_module, "_start_off_fast", fail)
        proc = self._cleanup(engine, tmp_path, address="<127.0.0.1:4242>")
        proc.kill.assert_called_once()

    def test_cleanup_kills_when_command_fails(self, engine, tmp_path, sent, sender, caplog):
        caplog.set_level(logging.WARNING, logger=manual_engine_module.__name__)
        sender.wait.return_value = 1
        proc = self._cleanup(engine, tmp_path, address="<127.0.0.1:4242>")
        proc.kill.assert_called_once()
        assert "exit code 1" in caplog.text

    def test_cleanup_kills_hung_sender_and_starter(self, engine, tmp_path, sent, sender, caplog):
        """A command stuck in flight at the deadline is given up on: both
        its sender and the starter are killed -- once, and said once"""
        caplog.set_level(logging.WARNING, logger=manual_engine_module.__name__)
        sender.wait.side_effect = [subprocess.TimeoutExpired("python", 0), 0]
        proc = self._cleanup(engine, tmp_path, address="<127.0.0.1:4242>")
        sender.kill.assert_called_once()
        proc.kill.assert_called_once()
        assert "did not shut down in time" not in caplog.text

    def test_cleanup_skips_starter_already_exited(self, engine, tmp_path, sent):
        """One that exited but wasn't reaped yet needs no shutdown command"""
        engine_, dag, node = engine
        with patch.object(manual_engine_module.subprocess, "Popen") as popen:
            popen.return_value.poll.return_value = None
            engine_.Bootstrap()
            engine_.Execute()
            engine_.Update()
            popen.return_value.poll.return_value = 0
            engine_.Cleanup()
        assert sent == []
        popen.return_value.kill.assert_not_called()

    def test_pid_recorded(self, engine, tmp_path):
        engine_, dag, node = engine
        with patch.object(manual_engine_module.subprocess, "Popen") as popen:
            popen.return_value.pid = 4242
            popen.return_value.poll.return_value = 0
            popen.return_value.returncode = 0
            engine_.Bootstrap()
            engine_.Execute()
        node_dir = (tmp_path / "flowman").resolve() / "nodes" / str(node.id)
        assert (node_dir / "starter.pid").read_text().split()[0] == "4242"

    def test_unrecordable_pid_still_tracked(self, engine, monkeypatch, caplog):
        """The starter is running: failing its node would lose track of it"""
        caplog.set_level(logging.WARNING, logger=manual_engine_module.__name__)

        def write(pid_file, pid):
            raise OSError("No space left on device")
        monkeypatch.setattr(manual_engine_module, "write_pid_file", write)
        engine_, dag, node = engine
        with patch.object(manual_engine_module.subprocess, "Popen") as popen:
            popen.return_value.pid = 4242
            engine_.Bootstrap()
            engine_.Execute()
        assert node.id in dag.internal.active_nodes
        assert node.internal.process is popen.return_value
        assert "No space left on device" in caplog.text

    def test_procd_pipes_removed_once_reaped(self, engine, tmp_path):
        _, _, node = engine
        node_dir = (tmp_path / "flowman").resolve() / "nodes" / str(node.id)
        node_dir.mkdir(parents=True)
        for name in ("procd_pipe.STARTER", "procd_pipe.STARTER.watchdog", "StarterLog"):
            (node_dir / name).write_text("")
        self._run_once(engine, returncode=0)
        assert not list(node_dir.glob("procd_pipe*"))
        assert (node_dir / "StarterLog").exists()

    def test_windows_procd_pipe_unique_per_node(self, make_jdl, fake_starter, monkeypatch):
        """Its default there is the same for every node: the second starter
        to run at once would fail its job"""
        monkeypatch.setattr(manual_engine_module, "_ON_WINDOWS", True)
        dag = HTCondorDataFlow(files=[str(make_jdl(n, task_id=i)) for i, n in enumerate("ab")]).generate()
        engine = ManualEngine(dag)
        with patch.object(manual_engine_module.subprocess, "Popen") as popen:
            engine.Bootstrap()
            engine.Execute()
        engine.ReleaseLock()
        pipes = [call.kwargs["env"]["_CONDOR_PROCD_ADDRESS"] for call in popen.call_args_list]
        assert len(set(pipes)) == 2
        assert all(pipe.startswith("\\\\.\\pipe\\htflow_") for pipe in pipes)

    def _sandbox_after_reaping(self, engine, tmp_path, *, killed=False):
        """Reap a starter (pid 4242) that left its sandbox behind; returns it"""
        engine_, _, node = engine
        sandbox = tmp_path / "flowman" / "execute" / "dir_4242"
        (sandbox / "scratch").mkdir(parents=True)
        with patch.object(manual_engine_module.subprocess, "Popen") as popen:
            popen.return_value.pid = 4242
            popen.return_value.poll.return_value = 0
            popen.return_value.returncode = 0
            engine_.Bootstrap()
            engine_.Execute()
            node.internal._killed = killed
            engine_.Update()
        return sandbox

    def test_windows_sandbox_removed_once_reaped(self, engine, tmp_path, monkeypatch):
        monkeypatch.setattr(manual_engine_module, "_ON_WINDOWS", True)
        assert not self._sandbox_after_reaping(engine, tmp_path).exists()

    def test_windows_killed_starters_sandbox_kept(self, engine, tmp_path, monkeypatch):
        """Its job may still be running there"""
        monkeypatch.setattr(manual_engine_module, "_ON_WINDOWS", True)
        assert self._sandbox_after_reaping(engine, tmp_path, killed=True).exists()

    def test_sandbox_removal_retried(self, tmp_path, monkeypatch):
        """The procd holding it may outlive its starter by a moment"""
        sandbox = tmp_path / "dir_4242"
        sandbox.mkdir()
        real, attempts = manual_engine_module.shutil.rmtree, []

        def rmtree(path, ignore_errors):
            attempts.append(path)
            if len(attempts) == 3:
                real(path)
        monkeypatch.setattr(manual_engine_module.shutil, "rmtree", rmtree)
        monkeypatch.setattr(manual_engine_module, "sleep", lambda s: None)
        manual_engine_module._remove_sandbox(sandbox)
        assert len(attempts) == 3
        assert not sandbox.exists()

    def test_sandbox_removal_given_up_on(self, tmp_path, monkeypatch):
        sandbox = tmp_path / "dir_4242"
        sandbox.mkdir()
        monkeypatch.setattr(manual_engine_module.shutil, "rmtree", lambda path, ignore_errors: None)
        monkeypatch.setattr(manual_engine_module, "SANDBOX_REMOVE_TIMEOUT", 0.2)
        manual_engine_module._remove_sandbox(sandbox)
        assert sandbox.exists()

    def test_pid_forgotten_once_reaped(self, engine, tmp_path):
        """A reaped starter's pid may be reused: the next run mustn't wait on it"""
        _, node = self._run_once(engine, returncode=0)
        node_dir = (tmp_path / "flowman").resolve() / "nodes" / str(node.id)
        assert not (node_dir / "starter.pid").exists()

    def test_pid_forgotten_after_cleanup(self, engine, tmp_path, sent):
        _, _, node = engine
        self._cleanup(engine, tmp_path, address="<127.0.0.1:4242>")
        node_dir = (tmp_path / "flowman").resolve() / "nodes" / str(node.id)
        assert not (node_dir / "starter.pid").exists()

    def test_cleanup_kills_after_shutdown_timeout(self, engine, tmp_path, sent):
        """A starter that accepted the command but never exits is killed"""
        timeout = subprocess.TimeoutExpired("condor_starter", manual_engine_module.STARTER_SHUTDOWN_TIMEOUT)
        proc = self._cleanup(engine, tmp_path, address="<127.0.0.1:4242>", wait=[timeout, 0])
        assert sent == ["<127.0.0.1:4242>"]
        proc.kill.assert_called_once()
        assert 0 < proc.wait.call_args_list[0].kwargs["timeout"] <= manual_engine_module.STARTER_SHUTDOWN_TIMEOUT

    def test_cleanup_caps_shutdowns_in_flight(self, make_jdl, fake_starter, monkeypatch):
        """At most MAX_CONCURRENT_SHUTDOWNS senders run at once: the oldest
        is finished before another is started"""
        monkeypatch.setattr(manual_engine_module, "MAX_CONCURRENT_SHUTDOWNS", 2)
        events = []

        def stop(self, d=None):
            events.append(("stop", self.jdl.name))
            self._sender = unittest_mock.MagicMock()

        def finish(self):
            if self._sender is not None:
                events.append(("finish", self.jdl.name))
                self._sender = None
        monkeypatch.setattr(manual_engine_module.ManualNode, "Stop", stop)
        monkeypatch.setattr(manual_engine_module.ManualNode, "FinishShutdown", finish)
        monkeypatch.setattr(manual_engine_module.ManualNode, "Wait", lambda self, d=None: None)

        jdls = [str(make_jdl(name, task_id=i)) for i, name in enumerate("abc", start=1)]
        dag = HTCondorDataFlow(files=jdls).generate()
        engine_ = ManualEngine(dag)
        with patch.object(manual_engine_module.subprocess, "Popen") as popen:
            popen.return_value.poll.return_value = None
            engine_.Bootstrap()
            engine_.Execute()
            engine_.Update()
            engine_.Cleanup()

        kinds = [kind for kind, _ in events]
        assert kinds == ["stop", "stop", "finish", "stop", "finish", "finish"]
        # Oldest first
        stopped = [name for kind, name in events if kind == "stop"]
        finished = [name for kind, name in events if kind == "finish"]
        assert finished == stopped

    def test_cleanup_shares_deadlines_across_nodes(self, make_jdl, fake_starter, monkeypatch):
        """Every node gets the same address/shutdown deadline, so stopping N
        starters takes no longer than stopping one"""
        stops, waits = [], []
        monkeypatch.setattr(manual_engine_module.ManualNode, "Stop", lambda self, d=None: stops.append(d))
        monkeypatch.setattr(manual_engine_module.ManualNode, "Wait", lambda self, d=None: waits.append(d))

        dag = HTCondorDataFlow(files=[str(make_jdl("a", task_id=1)), str(make_jdl("b", task_id=2))]).generate()
        engine_ = ManualEngine(dag)
        with patch.object(manual_engine_module.subprocess, "Popen") as popen:
            popen.return_value.poll.return_value = None
            engine_.Bootstrap()
            engine_.Execute()
            engine_.Update()
            engine_.Cleanup()

        assert len(stops) == 2 and stops[0] == stops[1] is not None
        assert len(waits) == 2 and waits[0] == waits[1] is not None

    def test_address_read_retried_after_permission_error(self, engine, sent):
        """On Windows, reading the address file mid-rename raises
        PermissionError: keep polling rather than give up and kill"""
        popen, node = self._run_once(engine, returncode=None)
        address_file = unittest_mock.MagicMock()
        address_file.read_text.side_effect = [PermissionError("in use"), "<127.0.0.1:4242>\n"]
        node.internal._address_file = address_file

        node.internal.Stop()
        assert sent == ["<127.0.0.1:4242>"]
        popen.return_value.kill.assert_not_called()

    def test_finished_log_reports_job_verdict(self, engine, caplog):
        """The starter's own exit code (0 here) isn't the job's, so it isn't
        reported as the node's"""
        caplog.set_level(logging.INFO, logger=manual_engine_module.__name__)
        _, node = self._run_once(engine, returncode=0)
        assert "exited with code 0" not in caplog.text
        assert f"Node {node.internal.jdl} finished: {node.internal.failure}" in caplog.text


class TestManualEngineInterruptPending:
    def test_no_launches_once_interrupt_pending(self, make_jdl):
        dag = HTCondorDataFlow(files=[str(make_jdl("a", task_id=1)), str(make_jdl("b", task_id=2))]).generate()
        engine = ManualEngine(dag)
        try:
            engine.Bootstrap()
            engine.interrupt_pending = True
            with patch.object(manual_engine_module.subprocess, "Popen") as popen:
                engine.Execute()
            popen.assert_not_called()
            assert len(dag.internal.ready_nodes) == 2
        finally:
            engine.ReleaseLock()


class TestMonitorEngineInterruptPending:
    def test_no_submits_once_interrupt_pending(self, make_jdl, monkeypatch):
        """An interrupt landing mid-batch stops the rest being submitted.
        Here, not test_monitor.py, as it needs no Schedd."""
        monkeypatch.setattr(monitor_engine_module, "htcondor2", unittest_mock.MagicMock())
        dag = HTCondorDataFlow(files=[str(make_jdl(n, task_id=i)) for i, n in enumerate("abc")]).generate()
        engine = monitor_engine_module.MonitorEngine(dag)
        submitted = []

        def submit(self, **kwargs):
            submitted.append(self.jdl)
            engine.interrupt_pending = True
        monkeypatch.setattr(monitor_engine_module.MonitorNode, "Execute", submit)
        try:
            engine.Bootstrap()
            engine.Execute()
            assert len(submitted) == 1
            assert len(dag.internal.active_nodes) == 1
            assert len(dag.internal.ready_nodes) == 2
        finally:
            engine.ReleaseLock()


class TestManualEngineCleanupRobustness:
    def test_failed_wait_does_not_stop_cleanup(self, make_jdl, monkeypatch):
        waited = []

        def wait(self, deadline=None):
            waited.append(self.jdl)
            if len(waited) == 1:
                raise PermissionError("process is terminating")
        monkeypatch.setattr(manual_engine_module.ManualNode, "Wait", wait)
        monkeypatch.setattr(manual_engine_module.ManualNode, "Stop", lambda self, d=None: None)

        dag = HTCondorDataFlow(files=[str(make_jdl("a", task_id=1)), str(make_jdl("b", task_id=2))]).generate()
        engine = ManualEngine(dag)
        with patch.object(manual_engine_module.subprocess, "Popen") as popen:
            popen.return_value.poll.return_value = None
            engine.Bootstrap()
            engine.Execute()
            engine.Update()
            engine.Cleanup()

        assert len(waited) == 2
        # The lock was released: another engine can acquire it
        ManualEngine(HTCondorDataFlow(files=[str(make_jdl("c", task_id=3))]).generate()).ReleaseLock()

    def test_failure_summary_logged_once(self, make_jdl, caplog):
        """Cleanup() right after Terminate() finished the run repeats nothing"""
        caplog.set_level(logging.ERROR, logger=manual_engine_module.__name__)
        dag = HTCondorDataFlow(files=[str(make_jdl("a", task_id=1))]).generate()
        engine = ManualEngine(dag)
        engine.Bootstrap()
        with patch.object(manual_engine_module.subprocess, "Popen", side_effect=OSError("failed earlier")):
            engine.Execute()

        assert engine.Terminate() is not None
        engine.Cleanup()
        assert caplog.text.count("####### Failed Nodes #######") == 1


class TestManualEngineCleanupWithNothingActive:
    def test_releases_lock_and_reports_failures(self, make_jdl, caplog):
        caplog.set_level(logging.ERROR, logger=manual_engine_module.__name__)
        dag = HTCondorDataFlow(files=[str(make_jdl("a", task_id=1))]).generate()
        engine = ManualEngine(dag)
        engine.Bootstrap()
        engine._had_failure = True
        next(iter(dag)).internal.Fail(dag, "failed earlier")

        engine.Cleanup()

        assert "failed earlier" in caplog.text
        # The lock was released: another engine can acquire it
        ManualEngine(HTCondorDataFlow(files=[str(make_jdl("b", task_id=2))]).generate()).ReleaseLock()


class TestManualEngineStarterChoice:
    """ExecutionConfig.condor_starter: None uses a starter when one is found,
    True requires one, False never looks for one."""

    def _engine(self, make_jdl, condor_starter):
        config = ExecutionConfig(condor_starter=condor_starter)
        dag = HTCondorDataFlow(files=[str(make_jdl("a", task_id=1))], config=config).generate()
        return ManualEngine(dag, config=config), dag

    @pytest.fixture
    def found(self, tmp_path, monkeypatch):
        starter = tmp_path / "condor_starter"
        monkeypatch.setattr(manual_engine_module, "_find_starter", lambda: starter)
        monkeypatch.setattr(manual_engine_module, "_starter_env", lambda: {})
        return starter

    def test_default_uses_found_starter(self, make_jdl, found, caplog):
        caplog.set_level(logging.INFO, logger=manual_engine_module.__name__)
        engine, _ = self._engine(make_jdl, None)
        engine.ReleaseLock()
        assert f"Launching nodes through {found}" in caplog.text

    def test_default_falls_back_to_direct(self, make_jdl, caplog):
        caplog.set_level(logging.INFO, logger=manual_engine_module.__name__)
        engine, _ = self._engine(make_jdl, None)
        engine.ReleaseLock()
        assert "No usable condor_starter found" in caplog.text

    def test_root_launches_directly_by_default(self, make_jdl, found, monkeypatch, caplog):
        """A condor_starter refuses to run jobs as root"""
        caplog.set_level(logging.INFO, logger=manual_engine_module.__name__)
        monkeypatch.setattr(manual_engine_module, "_running_as_root", lambda: True)
        engine, dag = self._engine(make_jdl, None)
        engine.ReleaseLock()
        assert "Running as root" in caplog.text
        assert next(iter(dag)).internal._starter is None

    def test_root_cannot_require_starter(self, make_jdl, found, monkeypatch):
        monkeypatch.setattr(manual_engine_module, "_running_as_root", lambda: True)
        with pytest.raises(manual_engine_module.EngineSetupError, match="as root"):
            self._engine(make_jdl, True)

    def test_disabled_never_looks(self, make_jdl, monkeypatch, caplog):
        caplog.set_level(logging.INFO, logger=manual_engine_module.__name__)
        monkeypatch.setattr(manual_engine_module, "_find_starter",
                            lambda: pytest.fail("_find_starter() called with condor_starter=False"))
        engine, _ = self._engine(make_jdl, False)
        engine.ReleaseLock()
        assert "condor_starter disabled" in caplog.text

    def test_required_uses_found_starter(self, make_jdl, found, caplog):
        caplog.set_level(logging.INFO, logger=manual_engine_module.__name__)
        engine, _ = self._engine(make_jdl, True)
        engine.ReleaseLock()
        assert f"Launching nodes through {found}" in caplog.text

    def test_stale_sandboxes_removed(self, make_jdl, found, tmp_path, monkeypatch):
        """Sandboxes left by killed starters of an earlier run are removed"""
        self._fake_alive(monkeypatch, lambda pid: False)
        stale = tmp_path / "flowman" / "execute" / "dir_4242"
        stale.mkdir(parents=True)
        (stale / "big.dat").write_text("scratch")

        engine, _ = self._engine(make_jdl, None)
        engine.ReleaseLock()
        assert not stale.exists()

    def test_live_starters_sandbox_kept(self, make_jdl, found, tmp_path, monkeypatch):
        """A sandbox whose starter is still alive is never removed"""
        self._fake_alive(monkeypatch, lambda pid: pid == 4242)
        live = tmp_path / "flowman" / "execute" / "dir_4242"
        live.mkdir(parents=True)

        engine, _ = self._engine(make_jdl, None)
        engine.ReleaseLock()
        assert live.exists()

    # A previous run's node directory, as one SIGKILLed mid-run leaves it
    def _leftover(self, tmp_path, *, node="0", pid="4242", host=None):
        node_dir = tmp_path / "flowman" / "nodes" / node
        node_dir.mkdir(parents=True, exist_ok=True)
        (node_dir / "starter.pid").write_text(f"{pid} {time.time()} {host or socket.gethostname()}\n")
        return node_dir

    @staticmethod
    def _fake_alive(monkeypatch, alive):
        """Fake which pids are alive, none of them reused"""
        monkeypatch.setattr(manual_engine_module, "pid_alive", alive)
        monkeypatch.setattr(starters_module, "pid_alive", alive)
        monkeypatch.setattr(starters_module, "_process_start", lambda pid: None)

    @pytest.fixture
    def no_sends(self, monkeypatch):
        """A leftover starter is never sent anything: it shuts itself down"""
        monkeypatch.setattr(manual_engine_module, "_start_off_fast",
                            lambda *a: pytest.fail("leftover starter sent a command"))

    @pytest.mark.parametrize("condor_starter", [None, False])
    def test_waits_for_orphaned_starter(self, condor_starter, make_jdl, found, tmp_path, monkeypatch, caplog, no_sends):
        caplog.set_level(logging.WARNING, logger=manual_engine_module.__name__)
        node_dir = self._leftover(tmp_path)
        (node_dir / "procd_pipe.STARTER").write_text("")
        alive = iter([True, True, True, False])
        self._fake_alive(monkeypatch, lambda pid: next(alive, False))
        monkeypatch.setattr(manual_engine_module, "sleep", lambda s: None)

        # Whatever the launch mode: a direct launch would run alongside the
        # orphaned starter's job just the same
        engine, _ = self._engine(make_jdl, condor_starter)
        engine.ReleaseLock()
        assert "Waiting for condor_starter 4242 left running by an earlier run" in caplog.text
        assert not (node_dir / "starter.pid").exists()
        assert not (node_dir / "procd_pipe.STARTER").exists()

    def test_orphaned_starter_that_wont_exit_fails_startup(self, make_jdl, found, tmp_path, monkeypatch, no_sends):
        node_dir = self._leftover(tmp_path)
        killed = []
        monkeypatch.setattr(manual_engine_module.os, "kill", lambda *a: killed.append(a))
        self._fake_alive(monkeypatch, lambda pid: True)
        monkeypatch.setattr(manual_engine_module, "ORPHAN_WAIT_TIMEOUT", 0.2)

        with pytest.raises(manual_engine_module.EngineSetupError, match="4242 left running"):
            self._engine(make_jdl, None)
        # Waited on, never killed: the pid may have been reused
        assert killed == []
        assert (node_dir / "starter.pid").exists()
        # The lock was released: once it is gone, another engine can acquire it
        self._fake_alive(monkeypatch, lambda pid: False)
        engine, _ = self._engine(make_jdl, None)
        engine.ReleaseLock()

    def test_reused_pid_not_waited_on(self, make_jdl, found, tmp_path, monkeypatch, caplog, no_sends):
        """e.g. after a reboot: a live process, but not the starter"""
        caplog.set_level(logging.WARNING, logger=manual_engine_module.__name__)
        node_dir = self._leftover(tmp_path)
        self._fake_alive(monkeypatch, lambda pid: True)
        monkeypatch.setattr(starters_module, "_process_start", lambda pid: time.time() + 3600)

        engine, _ = self._engine(make_jdl, None)
        engine.ReleaseLock()
        assert "left running" not in caplog.text
        assert not (node_dir / "starter.pid").exists()

    def test_other_hosts_starter_warned_about(self, make_jdl, found, tmp_path, monkeypatch, caplog, no_sends):
        """It can't be checked on, so the run continues -- leaving alone the
        sandbox it may still be using"""
        caplog.set_level(logging.WARNING, logger=manual_engine_module.__name__)
        node_dir = self._leftover(tmp_path, host="elsewhere.example")
        sandbox = tmp_path / "flowman" / "execute" / "dir_4242"
        sandbox.mkdir(parents=True)
        self._fake_alive(monkeypatch, lambda pid: False)

        engine, _ = self._engine(make_jdl, None)
        engine.ReleaseLock()
        assert "condor_starter 4242, left by an earlier run on host elsewhere.example" in caplog.text
        assert "Waiting for" not in caplog.text
        assert not (node_dir / "starter.pid").exists()
        assert sandbox.exists()

    def test_orphans_share_one_deadline(self, make_jdl, found, tmp_path, monkeypatch):
        """Many leftovers take no longer to wait on than one"""
        for n in range(3):
            self._leftover(tmp_path, node=str(n), pid=str(4000 + n))
        clock = [0.0]
        monkeypatch.setattr(manual_engine_module, "now", lambda: clock[0])

        def tick(seconds):
            clock[0] += seconds
        monkeypatch.setattr(manual_engine_module, "sleep", tick)
        # The first two take 100 seconds; the last never exits, and is given
        # only what is left of the shared deadline, not a deadline of its own
        self._fake_alive(monkeypatch, lambda pid: pid == 4002 or clock[0] < 100)

        with pytest.raises(manual_engine_module.EngineSetupError, match="4002 left running"):
            self._engine(make_jdl, None)
        assert clock[0] == pytest.approx(manual_engine_module.ORPHAN_WAIT_TIMEOUT, abs=0.2)

    def test_wait_allows_for_older_htcondor(self):
        """A starter ignoring PARENT_CHECK_INTERVAL checks every 120 seconds"""
        assert manual_engine_module.ORPHAN_WAIT_TIMEOUT >= (
            manual_engine_module.LEGACY_PARENT_CHECK_INTERVAL + manual_engine_module.STARTER_SHUTDOWN_TIMEOUT)

    def test_dead_pid_not_waited_on(self, make_jdl, found, tmp_path, monkeypatch, caplog, no_sends):
        caplog.set_level(logging.WARNING, logger=manual_engine_module.__name__)
        node_dir = self._leftover(tmp_path)
        (node_dir / "procd_pipe.STARTER").write_text("")
        self._fake_alive(monkeypatch, lambda pid: False)

        engine, _ = self._engine(make_jdl, None)
        engine.ReleaseLock()
        assert "left running" not in caplog.text
        assert not (node_dir / "starter.pid").exists()
        assert not (node_dir / "procd_pipe.STARTER").exists()

    def test_unreadable_pid_ignored(self, make_jdl, found, tmp_path, monkeypatch, no_sends):
        node_dir = self._leftover(tmp_path, pid="garbage")
        self._fake_alive(monkeypatch, lambda pid: True)

        engine, _ = self._engine(make_jdl, None)
        engine.ReleaseLock()
        assert not (node_dir / "starter.pid").exists()

    def test_required_but_missing_raises_and_releases_lock(self, make_jdl):
        with pytest.raises(manual_engine_module.EngineSetupError, match="found no usable condor_starter"):
            self._engine(make_jdl, True)

        # The lock was released: a second engine can acquire it
        engine, _ = self._engine(make_jdl, False)
        engine.ReleaseLock()


class TestExecuteCondorStarterFlags:
    def test_required_but_missing_exits_125(self, make_jdl, htflow_log, tmp_path):
        a = make_jdl("a", task_id=1)
        assert run_execute("--condor-starter", "--jdl", str(a), log_file=htflow_log) == 125
        assert exec_order(tmp_path / "exec.log") == []

    def test_disabled_launches_directly(self, make_jdl, htflow_log, tmp_path, monkeypatch):
        monkeypatch.setattr(manual_engine_module, "_find_starter",
                            lambda: pytest.fail("_find_starter() called under --no-condor-starter"))
        a = make_jdl("a", task_id=1)
        assert run_execute("--no-condor-starter", "--jdl", str(a), log_file=htflow_log) == 0
        assert exec_order(tmp_path / "exec.log") == [1]


class TestInterrupts:
    """execute's interrupt handling: the engine is cleaned up exactly once"""

    @pytest.fixture
    def interrupts(self):
        from htflow.commands.execute import _Interrupts
        interrupts = _Interrupts()
        interrupts.engine = unittest_mock.MagicMock()
        return interrupts

    def test_signal_cleans_up_and_exits(self, interrupts):
        with pytest.raises(SystemExit) as e:
            interrupts.handle(2, None)
        assert e.value.code == 1
        interrupts.engine.Cleanup.assert_called_once()

    def test_signal_during_cleanup_ignored(self, interrupts):
        """A second Ctrl+C while Cleanup() runs must not abandon it"""
        interrupts.engine.Cleanup.side_effect = lambda: interrupts.handle(2, None)
        with pytest.raises(SystemExit):
            interrupts.handle(2, None)
        interrupts.engine.Cleanup.assert_called_once()

    def test_signal_deferred_until_launch_finishes(self, interrupts):
        with pytest.raises(SystemExit):
            with interrupts.deferred():
                interrupts.handle(15, None)
                interrupts.engine.Cleanup.assert_not_called()
        interrupts.engine.Cleanup.assert_called_once()

    def test_signal_during_launch_tells_engine(self, interrupts):
        """So the engine stops launching tasks Cleanup() would only stop"""
        interrupts.engine.interrupt_pending = False
        with pytest.raises(SystemExit):
            with interrupts.deferred():
                interrupts.handle(2, None)
                assert interrupts.engine.interrupt_pending is True

    def test_held_signal_acted_on_when_launch_raises(self, interrupts, caplog):
        """The interrupt the user sent still cleans up if the launch fails"""
        with pytest.raises(SystemExit):
            with interrupts.deferred():
                interrupts.handle(15, None)
                raise RuntimeError("schedd unreachable")
        interrupts.engine.Cleanup.assert_called_once()
        assert "schedd unreachable" in caplog.text

    def test_launch_error_without_signal_propagates(self, interrupts):
        with pytest.raises(RuntimeError):
            with interrupts.deferred():
                raise RuntimeError("schedd unreachable")
        interrupts.engine.Cleanup.assert_not_called()

    def test_signal_after_run_finished_ignored(self, interrupts):
        """A late signal mustn't turn a finished run's exit code into 1"""
        interrupts.finished()
        interrupts.handle(15, None)
        interrupts.engine.Cleanup.assert_not_called()

    def test_no_signal_no_cleanup(self, interrupts):
        with interrupts.deferred():
            pass
        interrupts.engine.Cleanup.assert_not_called()

    def test_cleanup_only_once(self, interrupts):
        interrupts.cleanup()
        interrupts.cleanup()
        interrupts.engine.Cleanup.assert_called_once()

    def test_ignored_signals_stay_ignored(self):
        """A signal htflow was started with ignored (e.g. SIGINT for a
        background job of a non-interactive shell) stays ignored"""
        from htflow.commands.execute import install_handlers
        saved = {s_: signal.getsignal(s_) for s_ in (signal.SIGINT, signal.SIGTERM)}
        handler = lambda signum, frame: None
        try:
            signal.signal(signal.SIGINT, signal.SIG_IGN)
            installed = install_handlers(handler)
            assert signal.getsignal(signal.SIGINT) is signal.SIG_IGN
            assert signal.SIGINT not in installed
            assert signal.getsignal(signal.SIGTERM) is handler
        finally:
            for s_, h in saved.items():
                signal.signal(s_, h)

    def test_only_interrupt_signals_handled(self):
        """SIGHUP and SIGBREAK keep their default and end htflow: a manual
        engine's condor_starters then shut themselves down"""
        from htflow.commands.execute import INTERRUPT_SIGNALS
        assert set(INTERRUPT_SIGNALS) == {signal.SIGINT, signal.SIGTERM}


class TestExecuteErrorInRunLoop:
    def test_exception_propagates_without_cleanup(self, make_jdl, htflow_log, monkeypatch):
        """An exception escaping the run loop ends htflow without Cleanup():
        a manual engine's condor_starters notice and shut themselves down"""
        cleanups = []
        monkeypatch.setattr(ManualEngine, "Cleanup", lambda self: cleanups.append(True))

        def fail(self):
            raise OSError("cannot append to manual.state")
        monkeypatch.setattr(ManualEngine, "Update", fail)

        a = make_jdl("a", task_id=1)
        assert run_execute("--jdl", str(a), log_file=htflow_log) != 0
        assert "manual.state" in htflow_log.read_text()
        assert cleanups == []


class TestExecuteModeFlags:
    @pytest.mark.parametrize("flag", ["--condor-starter", "--no-condor-starter"])
    def test_rejected_by_other_engines(self, make_jdl, htflow_log, flag):
        a = make_jdl("a", task_id=1)
        argv = ["htflow", "--log-level", "DEBUG", "--log-file", str(htflow_log),
                "execute", "monitor", flag, "--jdl", str(a)]
        with patch.object(sys, "argv", argv):
            with pytest.raises(SystemExit) as e:
                main()
        assert e.value.code == 125
        assert "only applies to mode 'manual', not 'monitor'" in htflow_log.read_text()
