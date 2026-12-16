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

# ManualEngine end-to-end through a real local condor_starter (and the
# condor_submit -dump that builds each node's job ad). Every test requests
# real_condor_starter, so the whole file skips without a local HTCondor
# installation -- or fails under HTFLOW_REQUIRE_CONDOR=1 (see conftest.py).

import json
import os
import sys
import time
import shutil
import signal
import subprocess
import htcondor2
import pytest
from pathlib import Path

from htflow.config import ExecutionConfig
from htflow.dataflow import HTCondorDataFlow
from htflow.engines.manual import ManualEngine
from htflow.utils.starters import pid_alive

TASK = Path(__file__).parent / "task.py"

pytestmark = pytest.mark.timeout(120)


@pytest.fixture(autouse=True)
def isolated_workdir(tmp_path, monkeypatch):
    """Each test runs from its own tmp_path so flowman/ is isolated per-test"""
    monkeypatch.chdir(tmp_path)


def write_jdl(path, task_id, *, exit_code=0, task_args="", extra=(), queue="queue"):
    """A JDL running tests/task.py, which appends task_id to exec.log"""
    path.write_text("\n".join([
        f"executable = {sys.executable}",
        f"arguments = {TASK} --id {task_id} --log exec.log --exit-code {exit_code} {task_args}".rstrip(),
        *extra,
        queue,
    ]) + "\n")
    return path


def run_engine(jdls, config=None):
    """Drive ManualEngine to completion; return its exit code and each
    node's internal state keyed by JDL name (without extensions)"""
    config = config or ExecutionConfig()
    dag = HTCondorDataFlow(files=[str(j) for j in jdls], config=config).generate()
    engine = ManualEngine(dag, config=config)

    engine.Recover()
    engine.Bootstrap()
    while (code := engine.Terminate()) is None:
        engine.Execute()
        engine.Update()
        time.sleep(0.05)

    return code, {Path(node.internal.jdl).name.split(".")[0]: node.internal for node in dag}


def exec_order(path):
    return [int(line) for line in path.read_text().splitlines() if line.strip()] if path.exists() else []


def start_htflow(jdl, cwd):
    """`htflow execute manual --condor-starter` in a child process, seeing
    the same modules (the real HTCondor bindings among them) as this one"""
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join(p for p in sys.path if p)
    return subprocess.Popen(
        [sys.executable, "-m", "htflow", "--no-log", "execute", "manual", "--condor-starter", "--jdl", str(jdl)],
        cwd=cwd, env=env, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )


class TestManualEngineThroughStarter:
    def test_launches_through_starter(self, real_condor_starter, tmp_path):
        code, _ = run_engine([write_jdl(tmp_path / "a.sub", 1)])
        assert code == 0
        assert exec_order(tmp_path / "exec.log") == [1]
        assert list((tmp_path / "flowman" / "nodes").glob("*/StarterLog"))

    def test_chain_success(self, real_condor_starter, tmp_path):
        """a's stdout file is b's input, which orders them"""
        a = write_jdl(tmp_path / "a.sub", 1, extra=["output = a.out", "transfer_output_files = a.out"])
        b = write_jdl(tmp_path / "b.sub", 2, extra=["transfer_input_files = a.out"])
        code, _ = run_engine([a, b])
        assert code == 0
        assert exec_order(tmp_path / "exec.log") == [1, 2]

    def test_job_failure_orphans_child(self, real_condor_starter, tmp_path):
        a = write_jdl(tmp_path / "a.sub", 1, exit_code=3, extra=["output = a.out", "transfer_output_files = a.out"])
        b = write_jdl(tmp_path / "b.sub", 2, extra=["transfer_input_files = a.out"])
        code, nodes = run_engine([a, b])
        assert code == 1
        assert nodes["a"].IsFailed()
        assert nodes["a"].failure == "Exited with code 3"
        assert nodes["b"].IsOrphan()
        assert exec_order(tmp_path / "exec.log") == [1]

    def test_output_and_error_files_written(self, real_condor_starter, tmp_path):
        """Launching the executable directly discards stdout/stderr; the
        starter honors the JDL's output/error"""
        a = write_jdl(tmp_path / "a.sub", 1, task_args="--echo hello", extra=["output = out.txt", "error = err.txt"])
        code, _ = run_engine([a])
        assert code == 0
        assert (tmp_path / "out.txt").read_text().strip() == "hello"
        assert (tmp_path / "err.txt").exists()

    def test_job_event_log_written(self, real_condor_starter, tmp_path):
        a = write_jdl(tmp_path / "a.sub", 1, extra=["log = job.log"])
        code, _ = run_engine([a])
        assert code == 0
        events = (tmp_path / "job.log").read_text()
        assert "001 (" in events  # execute
        assert "005 (" in events  # terminated

    def test_relative_to_source_runs_from_jdl_directory(self, real_condor_starter, tmp_path):
        subdir = tmp_path / "sub"
        subdir.mkdir()
        a = write_jdl(subdir / "a.sub", 1)
        code, _ = run_engine([a], ExecutionConfig(relative_to_source=True))
        assert code == 0
        assert exec_order(subdir / "exec.log") == [1]
        assert not (tmp_path / "exec.log").exists()

    def test_multiple_procs_runs_first_only(self, real_condor_starter, tmp_path):
        """Matches launching the executable directly: one run per node"""
        a = write_jdl(tmp_path / "a.sub", 1, queue="queue 3")
        code, _ = run_engine([a])
        assert code == 0
        assert exec_order(tmp_path / "exec.log") == [1]

    @pytest.mark.skipif(os.name == "nt", reason="POSIX process groups (Windows uses CREATE_NEW_PROCESS_GROUP)")
    def test_starter_outside_htflow_process_group(self, real_condor_starter, tmp_path):
        """A terminal's Ctrl+C signals its whole foreground process group;
        the starter must not be in htflow's, or it dies on SIGINT (DaemonCore
        has no handler for it) instead of being shut down by Cleanup(). It
        stays in htflow's session, though: it is no daemon."""
        a = write_jdl(tmp_path / "a.sub", 1, task_args="--sleep 300")
        dag = HTCondorDataFlow(files=[str(a)]).generate()
        engine = ManualEngine(dag)
        engine.Bootstrap()
        engine.Execute()
        try:
            starter_pid = next(iter(dag)).internal.process.pid
            assert os.getpgid(starter_pid) != os.getpgid(0)
            assert os.getsid(starter_pid) == os.getsid(0)
        finally:
            engine.Cleanup()

    def test_cleanup_stops_job_and_removes_sandbox(self, real_condor_starter, tmp_path):
        a = write_jdl(tmp_path / "a.sub", 1, task_args="--sleep 300")
        dag = HTCondorDataFlow(files=[str(a)]).generate()
        engine = ManualEngine(dag)
        engine.Bootstrap()
        engine.Execute()

        execute = tmp_path / "flowman" / "execute"
        deadline = time.time() + 60
        while not (exec_order(tmp_path / "exec.log") and list(execute.glob("dir_*"))):
            assert time.time() < deadline, "job never started"
            time.sleep(0.1)

        engine.Cleanup()

        node = next(iter(dag))
        assert node.internal.process.poll() is not None
        assert not list(execute.glob("dir_*"))

        # Shut down by Cleanup()'s DC_OFF_FAST command (htflow no longer
        # sends any signal but kill, which wouldn't log this)
        starter_log = tmp_path / "flowman" / "nodes" / str(node.id) / "StarterLog"
        assert "Got SIGQUIT.  Performing fast shutdown." in starter_log.read_text()

    # A starter of an HTCondor older than 25.14.1/26.0.1 ignores
    # PARENT_CHECK_INTERVAL, first checking on htflow after 15 seconds and
    # then only every 120
    @pytest.mark.timeout(300)
    def test_starter_shuts_down_when_htflow_dies(self, real_condor_starter, tmp_path):
        """htflow killed outright, never running Cleanup(): its starter
        notices htflow is gone and shuts itself down fast -- killing its job
        and removing its sandbox -- and the next run waits for that before
        relaunching anything into its node directory"""
        a = write_jdl(tmp_path / "a.sub", 1, task_args="--sleep 300")
        node_dir = tmp_path / "flowman" / "nodes" / "0"
        execute = tmp_path / "flowman" / "execute"
        starter_pid = None

        htflow = start_htflow(a, tmp_path)
        try:
            deadline = time.time() + 60
            while not (exec_order(tmp_path / "exec.log") and list(execute.glob("dir_*"))):
                assert htflow.poll() is None, f"htflow exited with code {htflow.returncode}"
                assert time.time() < deadline, "job never started"
                time.sleep(0.1)
            starter_pid = int((node_dir / "starter.pid").read_text().split()[0])

            htflow.kill()
            htflow.wait()

            engine = ManualEngine(HTCondorDataFlow(files=[str(a)]).generate())
            engine.ReleaseLock()

            assert not pid_alive(starter_pid)
            assert not list(execute.glob("dir_*"))
            starter_log = (node_dir / "StarterLog").read_text()
            assert "shutting down fast" in starter_log
            assert "Performing fast shutdown." in starter_log
        finally:
            if htflow.poll() is None:
                htflow.kill()
                htflow.wait()
            # Never outlive the test, whatever failed: ask the starter for a
            # fast shutdown (POSIX), or as a last resort kill it (Windows)
            if starter_pid is not None and pid_alive(starter_pid):
                os.kill(starter_pid, getattr(signal, "SIGQUIT", signal.SIGTERM))

    def test_bare_executable_found_on_path(self, real_condor_starter, tmp_path, monkeypatch):
        """As when launched directly, though condor_submit wouldn't find it"""
        python = Path(sys.executable)
        monkeypatch.setenv("PATH", str(python.parent), prepend=os.pathsep)
        a = write_jdl(tmp_path / "a.sub", 1)
        a.write_text(a.read_text().replace(f"executable = {python}", f"executable = {python.name}"))
        code, nodes = run_engine([a])
        assert code == 0, nodes["a"].failure
        assert exec_order(tmp_path / "exec.log") == [1]

    def test_cluster_id_unique_per_node(self, real_condor_starter, tmp_path):
        """Else nodes naming files by $(ClusterId) overwrite each other's"""
        jdls = [write_jdl(tmp_path / f"{n}.sub", i, task_args=f"--echo {n}",
                          extra=["output = $(ClusterId).$(ProcId).out", "log = $(Cluster).log"])
                for i, n in enumerate("ab")]
        code, _ = run_engine(jdls)
        assert code == 0
        assert sorted(p.read_text().strip() for p in tmp_path.glob("*.0.out")) == ["a", "b"]
        assert len(list(tmp_path.glob("*.log"))) == 3  # one each, and exec.log

    def test_no_named_pipes_left(self, real_condor_starter, tmp_path):
        code, _ = run_engine([write_jdl(tmp_path / "a.sub", 1)])
        assert code == 0
        assert not [p for p in (tmp_path / "flowman").rglob("*") if p.is_fifo()]

    @pytest.mark.parametrize("universe", ["local", "scheduler"])
    def test_access_point_universes(self, real_condor_starter, tmp_path, universe):
        a = write_jdl(tmp_path / "a.sub", 1, extra=[f"universe = {universe}"])
        code, nodes = run_engine([a])
        assert code == 0, nodes["a"].failure
        assert exec_order(tmp_path / "exec.log") == [1]

    def test_parallel_universe_rejected(self, real_condor_starter, tmp_path):
        a = write_jdl(tmp_path / "a.sub", 1, extra=["universe = parallel", "machine_count = 1"])
        code, nodes = run_engine([a])
        assert code == 1
        assert "--no-condor-starter" in nodes["a"].failure
        assert exec_order(tmp_path / "exec.log") == []

    def _job_env(self, tmp_path, *extra):
        """The environment a job with these JDL lines actually runs with"""
        script = tmp_path / "env.py"
        script.write_text("import json, os\njson.dump(dict(os.environ), open('env.json', 'w'))\n")
        a = tmp_path / "a.sub"
        a.write_text("\n".join([f"executable = {sys.executable}", f"arguments = {script}", *extra, "queue"]) + "\n")
        code, nodes = run_engine([a])
        assert code == 0, nodes["a"].failure
        return json.loads((tmp_path / "env.json").read_text())

    @pytest.fixture
    def htflow_env(self, monkeypatch):
        monkeypatch.setenv("LC_ALL", "C")
        monkeypatch.setenv("TZ", "UTC")
        monkeypatch.setenv("BEARER_TOKEN", "s3cret")
        monkeypatch.setenv("BEARER_TOKEN_FILE", "/tokens/mine")
        monkeypatch.setenv("LSAN_OPTIONS", "verbosity=0")
        monkeypatch.setenv("HTFLOW_TEST_VAR", "extra")

    def test_environment_carried(self, real_condor_starter, tmp_path, htflow_env):
        env = self._job_env(tmp_path)
        assert env["PATH"] == os.environ["PATH"]
        assert env["LC_ALL"] == "C"
        assert env["TZ"] == "UTC"
        assert env["LSAN_OPTIONS"] == "verbosity=0"
        # Not on the list; and a token is never left on disk
        assert "HTFLOW_TEST_VAR" not in env
        assert "BEARER_TOKEN" not in env
        assert "BEARER_TOKEN_FILE" not in env
        assert "s3cret" not in (tmp_path / "flowman" / "nodes" / "0" / "job.ad").read_text()

    def test_jdl_environment_wins(self, real_condor_starter, tmp_path, htflow_env):
        env = self._job_env(tmp_path, 'environment = "TZ=EST LC_ALL=POSIX"', "getenv = HTFLOW_TEST_VAR, !LSAN_OPTIONS")
        assert env["TZ"] == "EST"
        assert env["LC_ALL"] == "POSIX"
        assert env["PATH"] == os.environ["PATH"]
        assert env["HTFLOW_TEST_VAR"] == "extra"
        assert "LSAN_OPTIONS" not in env

    def test_getenv_false_opts_out(self, real_condor_starter, tmp_path, htflow_env):
        assert "LSAN_OPTIONS" not in self._job_env(tmp_path, "getenv = false")


# ---------------------------------------------------------------------------
# Container jobs (Apptainer) through the starter
# ---------------------------------------------------------------------------
#
# Opt-in: these need Apptainer configured for HTCondor (SINGULARITY) and an
# image with /bin/sh, named by HTFLOW_TEST_CONTAINER_IMAGE -- a .sif path, an
# image directory, or a docker:// reference (which a hand-run starter always
# runs under Apptainer, since it never sees HasDocker). Without them they
# skip, even under HTFLOW_REQUIRE_CONDOR=1: no CI pool provides either yet.

@pytest.fixture
def container_image(real_condor_starter):
    if not sys.platform.startswith("linux"):
        pytest.skip("HTCondor only runs Apptainer containers on Linux")

    image = os.environ.get("HTFLOW_TEST_CONTAINER_IMAGE", "").strip()
    if not image:
        pytest.skip("HTFLOW_TEST_CONTAINER_IMAGE is not set")

    runtime = htcondor2.param.get("SINGULARITY")
    if not runtime or shutil.which(runtime) is None:
        pytest.skip("Apptainer is not configured for HTCondor here (its SINGULARITY setting)")

    return image


def write_container_jdl(path, image, script, *, extra=()):
    """A JDL running script with the container image's own /bin/sh"""
    path.write_text("\n".join([
        "universe = container",
        f"container_image = {image}",
        "executable = /bin/sh",
        "transfer_executable = false",
        f"arguments = \"-c '{script}'\"",
        *extra,
        "queue",
    ]) + "\n")
    return path


class TestManualEngineContainerThroughStarter:
    def test_job_runs_in_iwd(self, container_image, tmp_path):
        """Files the containerized job writes relative to its cwd land in the
        Iwd on the host, not in the starter's sandbox"""
        a = write_container_jdl(tmp_path / "a.sub", container_image,
                                "echo inside > marker.txt", extra=["output = out.txt"])
        code, nodes = run_engine([a])
        assert code == 0, nodes["a"].failure
        assert (tmp_path / "marker.txt").read_text().strip() == "inside"
        assert (tmp_path / "out.txt").exists()

    def test_chain_passes_files(self, container_image, tmp_path):
        a = write_container_jdl(tmp_path / "a.sub", container_image, "echo hello > a.out",
                                extra=["transfer_output_files = a.out"])
        b = write_container_jdl(tmp_path / "b.sub", container_image, "cat a.out > b.out",
                                extra=["transfer_input_files = a.out", "transfer_output_files = b.out"])
        code, nodes = run_engine([a, b])
        assert code == 0, nodes["a"].failure or nodes["b"].failure
        assert (tmp_path / "b.out").read_text().strip() == "hello"

    def test_tmpdir_is_discarded(self, container_image, tmp_path):
        """$TMPDIR is the starter's sandbox: usable while the job runs, gone
        (with the rest of the sandbox) once the starter exits"""
        a = write_container_jdl(tmp_path / "a.sub", container_image,
                                "echo x > $TMPDIR/scratch.txt && cat $TMPDIR/scratch.txt > copied.txt")
        code, nodes = run_engine([a])
        assert code == 0, nodes["a"].failure
        assert (tmp_path / "copied.txt").read_text().strip() == "x"
        assert not (tmp_path / "scratch.txt").exists()
        assert not list((tmp_path / "flowman" / "execute").glob("dir_*"))
