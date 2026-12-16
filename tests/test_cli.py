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

import time
import os
import subprocess
import sys
import json
import logging
import argparse
import pytest
from pathlib import Path
from unittest.mock import patch

from htflow.__main__ import main
from htflow.commands import cleanup
from htflow.commands._mode_flags import ModeFlag, misplaced_flags, reject_misplaced_flags
from htflow.commands.submit import htcondor as submit_htcondor
from htflow.utils.directory import ChangeDir
from htflow.utils.starters import write_pid_file
from htflow.utils.filelock import lock_exclusive_nonblocking, unlock


@pytest.fixture(autouse=True)
def undo_no_log():
    """run_cli() passes --no-log, which calls logging.disable(CRITICAL) for
    the whole process. Undo it, or whichever test this xdist worker runs
    next -- e.g. one of test_execute.py's, which read the log they wrote --
    finds logging silently off."""
    yield
    logging.disable(logging.NOTSET)


# ---------------------------------------------------------------------------
# Helper
# ---------------------------------------------------------------------------

def run_cli(*args, cwd=None):
    """Invoke main() with the given CLI args; returns the exit code (0 on success).

    Argument order follows argparse layout:
        [global-flags]  command  [command-flags]  [positional-args]
    Global flags (--no-log, --log-level, --log-file) go before the command name.
    Command flags (--jdl, --job-shapes) go after the command name.
    """
    argv = ["htflow", "--no-log", *args]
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


# ---------------------------------------------------------------------------
# convert
# ---------------------------------------------------------------------------

class TestConvert:
    def test_exit_code_success(self, make_sub, tmp_path):
        a = make_sub("a")
        dag = tmp_path / "out.dag"
        assert run_cli("convert", str(dag), "--jdl", str(a)) == 0

    def test_creates_dag_file(self, make_sub, tmp_path):
        a = make_sub("a")
        dag = tmp_path / "out.dag"
        run_cli("convert", str(dag), "--jdl", str(a))
        assert dag.exists()

    def test_dag_contains_job_lines(self, make_sub, tmp_path, node_name):
        a = make_sub("a")
        b = make_sub("b")
        dag = tmp_path / "out.dag"
        run_cli("convert", str(dag), "--jdl", str(a), str(b))
        content = dag.read_text()
        assert f"JOB {node_name(a)}" in content
        assert f"JOB {node_name(b)}" in content

    def test_dag_contains_parent_child(self, make_sub, tmp_path, node_name):
        a = make_sub("a", outputs=["link.txt"])
        b = make_sub("b", inputs=["link.txt"])
        dag = tmp_path / "out.dag"
        run_cli("convert", str(dag), "--jdl", str(a), str(b))
        assert f"PARENT {node_name(a)} CHILD {node_name(b)}" in dag.read_text()

    def test_default_filename(self, make_sub, tmp_path):
        a = make_sub("a")
        run_cli("convert", "--jdl", str(a), cwd=tmp_path)
        assert (tmp_path / "dataflow.dag").exists()

    def test_with_job_shapes(self, make_sub, tmp_path, node_name):
        a = make_sub("a", extra="JobType = worker")
        b = make_sub("b", inputs=["out.txt"])
        shapes_file = tmp_path / "shapes.json"
        shapes_file.write_text(json.dumps({"worker": {"OutputFiles": "out.txt"}}))
        dag = tmp_path / "out.dag"
        run_cli("convert", str(dag), "--jdl", str(a), str(b), "--job-shapes", str(shapes_file), cwd=tmp_path)
        assert f"PARENT {node_name(a)} CHILD {node_name(b)}" in dag.read_text()

    def test_prints_output_path(self, make_sub, tmp_path, capsys):
        a = make_sub("a")
        dag = tmp_path / "out.dag"
        run_cli("convert", str(dag), "--jdl", str(a))
        assert str(dag) in capsys.readouterr().out

    def test_diamond_topology_written_correctly(self, make_sub, tmp_path, node_name):
        """End-to-end through the actual CLI path (arg parsing -> collect_jdl_files
        -> HTCondorDataFlow -> write()), not just HTCondorDataFlow directly."""
        a = make_sub("a", outputs=["shared.txt"])
        b = make_sub("b", inputs=["shared.txt"], outputs=["b_out.txt"])
        c = make_sub("c", inputs=["shared.txt"], outputs=["c_out.txt"])
        e = make_sub("e", inputs=["b_out.txt", "c_out.txt"])
        dag = tmp_path / "out.dag"
        assert run_cli("convert", str(dag), "--jdl", str(a), str(b), str(c), str(e)) == 0
        content = dag.read_text()
        assert content.count("PARENT") == 2
        assert f"PARENT {node_name(a)} CHILD {node_name(b)} {node_name(c)}" in content
        assert f"PARENT {node_name(b)} {node_name(c)} CHILD {node_name(e)}" in content


# ---------------------------------------------------------------------------
# show files
# ---------------------------------------------------------------------------

class TestShowFiles:
    def test_exit_code_success(self, make_sub):
        a = make_sub("a", outputs=["x.txt"])
        assert run_cli("show", "files", "--jdl", str(a)) == 0

    def test_prints_root_files(self, make_sub, capsys):
        a = make_sub("a", inputs=["ext.txt"])
        run_cli("show", "files", "--jdl", str(a))
        assert "ext.txt" in capsys.readouterr().out

    def test_prints_leaf_files(self, make_sub, capsys):
        a = make_sub("a", outputs=["out.txt"])
        run_cli("show", "files", "--jdl", str(a))
        assert "out.txt" in capsys.readouterr().out

    def test_prints_intermediate_files(self, make_sub, capsys):
        a = make_sub("a", outputs=["mid.txt"])
        b = make_sub("b", inputs=["mid.txt"])
        run_cli("show", "files", "--jdl", str(a), str(b))
        assert "mid.txt" in capsys.readouterr().out

    def test_shows_protocol_header(self, make_sub, capsys):
        a = make_sub("a", outputs=["x.txt"])
        run_cli("show", "files", "--jdl", str(a))
        assert "CEDAR files in dataflow" in capsys.readouterr().out

    def test_shows_table_header(self, make_sub, capsys):
        a = make_sub("a", outputs=["x.txt"])
        run_cli("show", "files", "--jdl", str(a))
        out = capsys.readouterr().out
        assert "Gen" in out
        assert "Consumers" in out

    def test_gen_dash_for_external_input(self, make_sub, capsys):
        a = make_sub("a", inputs=["ext.txt"])
        run_cli("show", "files", "--jdl", str(a))
        line = next(l for l in capsys.readouterr().out.splitlines() if "ext.txt" in l)
        assert "  -  " in line

    def test_gen_T_for_produced_file(self, make_sub, capsys):
        a = make_sub("a", outputs=["out.txt"])
        run_cli("show", "files", "--jdl", str(a))
        line = next(l for l in capsys.readouterr().out.splitlines() if "out.txt" in l)
        assert "  T  " in line

    def test_consumer_count(self, make_sub, capsys):
        a = make_sub("a", outputs=["x.txt"])
        b = make_sub("b", inputs=["x.txt"])
        c = make_sub("c", inputs=["x.txt"])
        run_cli("show", "files", "--jdl", str(a), str(b), str(c))
        line = next(l for l in capsys.readouterr().out.splitlines() if "x.txt" in l)
        assert "2" in line


# ---------------------------------------------------------------------------
# show types
# ---------------------------------------------------------------------------

class TestShowTypes:
    def test_no_job_type_prints_empty_message(self, make_sub, capsys):
        a = make_sub("a", outputs=["x.txt"])
        run_cli("show", "types", "--jdl", str(a))
        assert "No job types defined" in capsys.readouterr().out

    def test_prints_defined_types(self, make_sub, capsys):
        a = make_sub("a", extra="JobType = worker")
        run_cli("show", "types", "--jdl", str(a))
        assert "worker" in capsys.readouterr().out

    def test_with_job_shapes_loaded(self, make_sub, tmp_path):
        a = make_sub("a", extra="JobType = worker")
        shapes_file = tmp_path / "shapes.json"
        shapes_file.write_text(json.dumps({"worker": {}}))
        assert run_cli("show", "types", "--jdl", str(a), "--job-shapes", str(shapes_file)) == 0


# ---------------------------------------------------------------------------
# Error handling
# ---------------------------------------------------------------------------

# ---------------------------------------------------------------------------
# --dir input source
# ---------------------------------------------------------------------------

class TestDirInput:
    def test_dir_flag_success(self, make_sub, tmp_path):
        make_sub("a", outputs=["x.txt"])
        dag = tmp_path / "out.dag"
        assert run_cli("convert", str(dag), "--dir", str(tmp_path)) == 0

    def test_dir_creates_dag(self, make_sub, tmp_path):
        make_sub("a", outputs=["x.txt"])
        dag = tmp_path / "out.dag"
        run_cli("convert", str(dag), "--dir", str(tmp_path))
        assert dag.exists()

    def test_no_input_source_exits_2(self, tmp_path):
        dag = tmp_path / "out.dag"
        assert run_cli("convert", str(dag)) == 2

    def test_empty_dir_exits_2(self, tmp_path):
        dag = tmp_path / "out.dag"
        empty = tmp_path / "empty"
        empty.mkdir()
        assert run_cli("convert", str(dag), "--dir", str(empty)) == 2

    def test_jdl_and_dir_combined(self, make_sub, tmp_path):
        a = make_sub("a", outputs=["link.txt"])
        d = tmp_path / "more"
        d.mkdir()
        b = make_sub("b", inputs=["link.txt"])
        b.rename(d / "b.sub")
        dag = tmp_path / "out.dag"
        assert run_cli("convert", str(dag), "--jdl", str(a), "--dir", str(d)) == 0

    def test_jdl_flag_repeated(self, make_sub, tmp_path, node_name):
        a = make_sub("a", outputs=["link.txt"])
        b = make_sub("b", inputs=["link.txt"])
        dag = tmp_path / "out.dag"
        code = run_cli("convert", str(dag), "--jdl", str(a), "--jdl", str(b))
        assert code == 0
        assert f"JOB {node_name(a)}" in dag.read_text()
        assert f"JOB {node_name(b)}" in dag.read_text()

    def test_dir_flag_repeated(self, make_sub, tmp_path, node_name):
        d1 = tmp_path / "d1"
        d2 = tmp_path / "d2"
        d1.mkdir()
        d2.mkdir()
        a = make_sub("a")
        a.rename(d1 / "a.sub")
        b = make_sub("b")
        b.rename(d2 / "b.sub")
        dag = tmp_path / "out.dag"
        code = run_cli("convert", str(dag), "--dir", str(d1), "--dir", str(d2))
        assert code == 0
        assert f"JOB {node_name(d1 / 'a.sub')}" in dag.read_text()
        assert f"JOB {node_name(d2 / 'b.sub')}" in dag.read_text()


class TestErrorHandling:
    def test_missing_jdl_file_exits_125(self, tmp_path):
        dag = tmp_path / "out.dag"
        code = run_cli("convert", str(dag), "--jdl", str(tmp_path / "nonexistent.sub"))
        assert code == 125

    def test_assumption_violation_exits_125(self, make_sub, tmp_path):
        a = make_sub("a", outputs=["dup.txt"])
        b = make_sub("b", outputs=["dup.txt"])
        dag = tmp_path / "out.dag"
        code = run_cli("convert", str(dag), "--jdl", str(a), str(b))
        assert code == 125

    def test_invalid_job_shapes_path_exits_125(self, make_sub, tmp_path):
        a = make_sub("a")
        dag = tmp_path / "out.dag"
        code = run_cli("convert", str(dag), "--jdl", str(a), "--job-shapes", str(tmp_path / "nope.json"))
        assert code == 125

    def test_invalid_job_shapes_json_exits_125(self, make_sub, tmp_path):
        a = make_sub("a")
        bad_json = tmp_path / "bad.json"
        bad_json.write_text("not valid json {{{")
        dag = tmp_path / "out.dag"
        code = run_cli("convert", str(dag), "--jdl", str(a), "--job-shapes", str(bad_json))
        assert code == 125


# ---------------------------------------------------------------------------
# --resolve-from
# ---------------------------------------------------------------------------

class TestResolveFrom:
    def test_relative_path_exits_2(self, make_sub, tmp_path):
        a = make_sub("a")
        dag = tmp_path / "out.dag"
        code = run_cli("convert", str(dag), "--jdl", str(a), "--resolve-from", "relative/path")
        assert code == 2

    def test_nonexistent_dir_exits_2(self, make_sub, tmp_path):
        a = make_sub("a")
        dag = tmp_path / "out.dag"
        code = run_cli("convert", str(dag), "--jdl", str(a), "--resolve-from", str(tmp_path / "nope"))
        assert code == 2

    def test_mutually_exclusive_with_relative_to_source_exits_2(self, make_sub, tmp_path):
        a = make_sub("a")
        dag = tmp_path / "out.dag"
        code = run_cli(
            "convert", str(dag), "--jdl", str(a),
            "--relative-to-source", "--resolve-from", str(tmp_path),
        )
        assert code == 2

    def test_valid_absolute_dir_succeeds(self, make_sub, tmp_path):
        a = make_sub("a")
        dag = tmp_path / "out.dag"
        target = tmp_path / "target"
        target.mkdir()
        assert run_cli("convert", str(dag), "--jdl", str(a), "--resolve-from", str(target)) == 0
        assert "DIR" not in dag.read_text()

    def test_valid_dir_rewrites_relative_transfer_file_absolute(self, make_sub, tmp_path):
        a = make_sub("a", inputs=["data.txt"])
        dag = tmp_path / "out.dag"
        target = tmp_path / "target"
        target.mkdir()
        assert run_cli("convert", str(dag), "--jdl", str(a), "--resolve-from", str(target), cwd=tmp_path) == 0

        resolved = tmp_path / "flowman" / "produced" / "resolved" / "a.sub.resolved"
        assert resolved.exists()
        assert f"transfer_input_files = {target / 'data.txt'}" in resolved.read_text()


# ---------------------------------------------------------------------------
# submit htcondor
# ---------------------------------------------------------------------------
#
# These exercise the CLI-level plumbing only (subparser wiring, arg
# forwarding, submit-description construction via --dry-run). They never
# touch a real Schedd -- htcondor2.Schedd()/schedd.submit() is only reached
# when --dry-run is absent, which none of these tests do.

class TestSubmitHtcondorQuoting:
    def test_plain_value_unquoted(self):
        assert submit_htcondor._submit_string("execute manual") == '"execute manual"'

    def test_embedded_double_quote_is_doubled(self):
        assert submit_htcondor._submit_string('say "hi"') == '"say ""hi"""'

    def test_arguments_plain_values_unquoted(self):
        assert submit_htcondor._submit_arguments(["execute", "manual"]) == '"execute manual"'

    def test_arguments_whitespace_value_single_quoted(self):
        assert submit_htcondor._submit_arguments(["--jdl", "C:\\a dir\\a.sub"]) == "\"--jdl 'C:\\a dir\\a.sub'\""

    def test_arguments_embedded_double_quote_is_doubled(self):
        assert submit_htcondor._submit_arguments(['say"hi"']) == '"say""hi"""'

    def test_arguments_embedded_single_quote_is_doubled_and_wrapped(self):
        assert submit_htcondor._submit_arguments(["it's here"]) == "\"'it''s here'\""


class TestSubmitHtcondor:
    def test_missing_mode_exits_2(self, make_sub):
        a = make_sub("a")
        assert run_cli("submit", "htcondor", "--jdl", str(a)) == 2

    def test_missing_backend_exits_2(self, make_sub):
        a = make_sub("a")
        assert run_cli("submit", "--jdl", str(a)) == 2

    def test_unknown_backend_exits_2(self, make_sub):
        a = make_sub("a")
        assert run_cli("submit", "nope", "--jdl", str(a)) == 2

    def test_missing_python_executable_exits_125(self, make_sub, monkeypatch):
        monkeypatch.setattr(submit_htcondor.shutil, "which", lambda name: None)
        a = make_sub("a")
        assert run_cli("submit", "htcondor", "--jdl", str(a), "--mode", "manual", "--dry-run") == 125

    def test_invalid_dataflow_exits_125_before_building_submit(self, make_sub, monkeypatch):
        monkeypatch.setattr(submit_htcondor.shutil, "which", lambda name: "/usr/bin/python3")
        a = make_sub("a", outputs=["dup.txt"])
        b = make_sub("b", outputs=["dup.txt"])
        code = run_cli("submit", "htcondor", "--jdl", str(a), str(b), "--mode", "manual", "--dry-run")
        assert code == 125

    def test_dry_run_does_not_touch_schedd(self, make_sub, monkeypatch):
        monkeypatch.setattr(submit_htcondor.shutil, "which", lambda name: "/usr/bin/python3")
        submitted = []
        monkeypatch.setattr(submit_htcondor.htcondor2, "Schedd", lambda: submitted.append(True))
        a = make_sub("a")
        assert run_cli("submit", "htcondor", "--jdl", str(a), "--mode", "manual", "--dry-run") == 0
        assert submitted == []

    def test_manual_mode_uses_vanilla_universe(self, make_sub, capsys, monkeypatch):
        monkeypatch.setattr(submit_htcondor.shutil, "which", lambda name: "/usr/bin/python3")
        a = make_sub("a")
        assert run_cli("submit", "htcondor", "--jdl", str(a), "--mode", "manual", "--dry-run") == 0
        out = capsys.readouterr().out
        assert "universe = vanilla" in out
        assert "execute manual" in out
        assert str(a.resolve()) in out

    def test_manual_mode_default_forwards_getenv(self, make_sub, capsys, monkeypatch):
        """Default (non-'--no-shared-fs') mode already assumes a shared
        environment with the submit host, so it forwards the same
        CONDOR_CONFIG/PYTHONPATH/etc as monitor mode."""
        monkeypatch.setattr(submit_htcondor.shutil, "which", lambda name: "/usr/bin/python3")
        a = make_sub("a")
        assert run_cli("submit", "htcondor", "--jdl", str(a), "--mode", "manual", "--dry-run") == 0
        assert "getenv = CONDOR_CONFIG,_CONDOR_*,PATH,PYTHONPATH" in capsys.readouterr().out

    def test_monitor_mode_uses_local_universe(self, make_sub, capsys, monkeypatch):
        monkeypatch.setattr(submit_htcondor.shutil, "which", lambda name: "/usr/bin/python3")
        a = make_sub("a")
        assert run_cli("submit", "htcondor", "--jdl", str(a), "--mode", "monitor", "--dry-run") == 0
        out = capsys.readouterr().out
        assert "universe = local" in out
        assert "execute monitor" in out

    def test_interval_forwarded(self, make_sub, capsys, monkeypatch):
        monkeypatch.setattr(submit_htcondor.shutil, "which", lambda name: "/usr/bin/python3")
        a = make_sub("a")
        assert run_cli("submit", "htcondor", "--jdl", str(a), "--mode", "manual", "--interval", "5", "--dry-run") == 0
        assert "--interval 5.0" in capsys.readouterr().out

    def test_relative_to_source_forwarded(self, make_sub, capsys, monkeypatch):
        monkeypatch.setattr(submit_htcondor.shutil, "which", lambda name: "/usr/bin/python3")
        a = make_sub("a")
        code = run_cli("submit", "htcondor", "--jdl", str(a), "--mode", "manual", "--relative-to-source", "--dry-run")
        assert code == 0
        assert "--relative-to-source" in capsys.readouterr().out

    def test_resolve_from_forwarded(self, make_sub, tmp_path, capsys, monkeypatch):
        monkeypatch.setattr(submit_htcondor.shutil, "which", lambda name: "/usr/bin/python3")
        a = make_sub("a")
        target = tmp_path / "target"
        target.mkdir()
        code = run_cli("submit", "htcondor", "--jdl", str(a), "--mode", "manual", "--resolve-from", str(target), "--dry-run")
        assert code == 0
        assert f"--resolve-from {target}" in capsys.readouterr().out

    def test_job_shapes_forwarded(self, make_sub, tmp_path, capsys, monkeypatch):
        monkeypatch.setattr(submit_htcondor.shutil, "which", lambda name: "/usr/bin/python3")
        a = make_sub("a", extra="JobType = worker")
        shapes_file = tmp_path / "shapes.json"
        shapes_file.write_text(json.dumps({"worker": {}}))
        code = run_cli("submit", "htcondor", "--jdl", str(a), "--mode", "manual", "--job-shapes", str(shapes_file), "--dry-run")
        assert code == 0
        assert "--job-shapes" in capsys.readouterr().out

    def test_uses_python_module_invocation(self, make_sub, capsys, monkeypatch):
        """'python -m htflow ...', not the 'htflow' console-script entry
        point -- that's a shebang script on POSIX but a compiled .exe on
        Windows, while 'python -m htflow' means the same thing everywhere."""
        monkeypatch.setattr(submit_htcondor.shutil, "which", lambda name: "/usr/bin/python3")
        a = make_sub("a")
        assert run_cli("submit", "htcondor", "--jdl", str(a), "--mode", "manual", "--dry-run") == 0
        out = capsys.readouterr().out
        assert "executable = /usr/bin/python3" in out
        assert "arguments = " in out
        assert "-m htflow execute manual" in out
        assert "transfer_executable = false" in out
        assert "shell = " not in out

    def test_python_name_picks_python_on_windows(self, monkeypatch):
        """Windows' installer registers only 'python.exe' (same PEP 394
        gotcha as tests.yml's matrix). Monkeypatches _is_windows(), not
        the real os.name -- that leaks into pytest's own internals."""
        monkeypatch.setattr(submit_htcondor, "_is_windows", lambda: True)
        assert submit_htcondor._python_name() == "python"

    def test_python_name_picks_python3_elsewhere(self, monkeypatch):
        monkeypatch.setattr(submit_htcondor, "_is_windows", lambda: False)
        assert submit_htcondor._python_name() == "python3"


class TestSubmitHtcondorNoSharedFs:
    def test_rejected_with_monitor_mode(self, make_sub, monkeypatch):
        monkeypatch.setattr(submit_htcondor.shutil, "which", lambda name: "/usr/bin/python3")
        a = make_sub("a")
        code = run_cli("submit", "htcondor", "--jdl", str(a), "--mode", "monitor", "--no-shared-fs", "--dry-run")
        assert code == 125

    def test_sets_transfer_files(self, make_sub, capsys, monkeypatch):
        monkeypatch.setattr(submit_htcondor.shutil, "which", lambda name: "/usr/bin/python3")
        a = make_sub("a", inputs=["ext.txt"])
        code = run_cli("submit", "htcondor", "--jdl", str(a), "--mode", "manual", "--no-shared-fs", "--dry-run")
        assert code == 0
        out = capsys.readouterr().out
        assert "should_transfer_files = YES" in out
        assert "transfer_input_files" in out
        assert a.name in out
        assert "ext.txt" in out
        assert "transfer_output_files" in out
        assert "flowman" in out

    def test_does_not_forward_getenv(self, make_sub, capsys, monkeypatch):
        """--no-shared-fs opts OUT of the shared-environment assumption --
        forwarding the submitter's own CONDOR_CONFIG/PYTHONPATH there
        would be wrong, not just unnecessary."""
        monkeypatch.setattr(submit_htcondor.shutil, "which", lambda name: "/usr/bin/python3")
        a = make_sub("a")
        code = run_cli("submit", "htcondor", "--jdl", str(a), "--mode", "manual", "--no-shared-fs", "--dry-run")
        assert code == 0
        assert "getenv = " not in capsys.readouterr().out

    def test_jdl_argument_uses_basename(self, make_sub, capsys, monkeypatch):
        monkeypatch.setattr(submit_htcondor.shutil, "which", lambda name: "/usr/bin/python3")
        a = make_sub("a")
        code = run_cli("submit", "htcondor", "--jdl", str(a), "--mode", "manual", "--no-shared-fs", "--dry-run")
        assert code == 0
        assert f"--jdl {a.name}" in capsys.readouterr().out

    def test_basename_collision_exits_125(self, make_sub, tmp_path, monkeypatch):
        monkeypatch.setattr(submit_htcondor.shutil, "which", lambda name: "/usr/bin/python3")
        a = make_sub("a")
        d = tmp_path / "other"
        d.mkdir()
        clash = d / a.name
        clash.write_text(a.read_text())
        code = run_cli("submit", "htcondor", "--jdl", str(a), str(clash), "--mode", "manual", "--no-shared-fs", "--dry-run")
        assert code == 125

    def test_root_collides_with_jdl_basename_exits_125(self, make_sub, monkeypatch):
        monkeypatch.setattr(submit_htcondor.shutil, "which", lambda name: "/usr/bin/python3")
        a = make_sub("a", inputs=["other/a.sub"])
        code = run_cli("submit", "htcondor", "--jdl", str(a), "--mode", "manual", "--no-shared-fs", "--dry-run")
        assert code == 125

    def test_job_shapes_collides_with_jdl_basename_exits_125(self, make_sub, tmp_path, monkeypatch):
        monkeypatch.setattr(submit_htcondor.shutil, "which", lambda name: "/usr/bin/python3")
        a = make_sub("a")
        d = tmp_path / "shapes"
        d.mkdir()
        shapes = d / a.name
        shapes.write_text("{}")
        code = run_cli("submit", "htcondor", "--jdl", str(a), "--mode", "manual", "--no-shared-fs", "--job-shapes", str(shapes), "--dry-run")
        assert code == 125

    def test_url_root_passes_through_uncorrupted(self, make_sub, capsys, monkeypatch):
        monkeypatch.setattr(submit_htcondor.shutil, "which", lambda name: "/usr/bin/python3")
        a = make_sub("a", inputs=["osdf:///osg-htc.org/some/path/ext.txt"])
        code = run_cli("submit", "htcondor", "--jdl", str(a), "--mode", "manual", "--no-shared-fs", "--dry-run")
        assert code == 0
        assert "osdf:///osg-htc.org/some/path/ext.txt" in capsys.readouterr().out

    def test_url_leaf_excluded_from_transfer_output(self, make_sub, capsys, monkeypatch):
        monkeypatch.setattr(submit_htcondor.shutil, "which", lambda name: "/usr/bin/python3")
        a = make_sub("a", outputs=["osdf:///osg-htc.org/results/out.txt"])
        code = run_cli("submit", "htcondor", "--jdl", str(a), "--mode", "manual", "--no-shared-fs", "--dry-run")
        assert code == 0
        out = capsys.readouterr().out
        transfer_output_line = next(l for l in out.splitlines() if l.startswith("transfer_output_files"))
        assert "osdf" not in transfer_output_line
        assert "flowman" in transfer_output_line

    def test_intermediate_files_never_transferred(self, make_sub, capsys, monkeypatch):
        monkeypatch.setattr(submit_htcondor.shutil, "which", lambda name: "/usr/bin/python3")
        a = make_sub("a", inputs=["ext.txt"], outputs=["mid.txt"])
        b = make_sub("b", inputs=["mid.txt"], outputs=["final.txt"])
        code = run_cli("submit", "htcondor", "--jdl", str(a), str(b), "--mode", "manual", "--no-shared-fs", "--dry-run")
        assert code == 0
        out = capsys.readouterr().out
        assert "mid.txt" not in out
        assert "ext.txt" in out
        assert "final.txt" in out

    def test_works_with_dir_input(self, make_sub, tmp_path, capsys, monkeypatch):
        monkeypatch.setattr(submit_htcondor.shutil, "which", lambda name: "/usr/bin/python3")
        a = make_sub("a", outputs=["a_out.txt"])
        code = run_cli("submit", "htcondor", "--dir", str(tmp_path), "--mode", "manual", "--no-shared-fs", "--dry-run")
        assert code == 0
        out = capsys.readouterr().out
        assert f"--jdl {a.name}" in out
        assert a.name in out
        assert "a_out.txt" in out

    def test_dir_input_transfer_paths_are_absolute(self, tmp_path, capsys, monkeypatch):
        """Regression: transfer_input_files must be absolute even when --dir
        or a root file's own entry was written relative -- otherwise the
        .sub file breaks once submitted from a directory other than the one
        htflow ran in (e.g. a flowman node driven by DAGMan)."""
        monkeypatch.setattr(submit_htcondor.shutil, "which", lambda name: "/usr/bin/python3")
        monkeypatch.chdir(tmp_path)
        jobs = tmp_path / "jobs"
        jobs.mkdir()
        (jobs / "a.sub").write_text("executable = a.sh\ntransfer_input_files = ext.txt\nqueue\n")
        (tmp_path / "ext.txt").write_text("x")

        code = run_cli("submit", "htcondor", "--dir", "jobs", "--mode", "manual", "--no-shared-fs", "--dry-run")
        assert code == 0
        out = capsys.readouterr().out
        transfer_line = next(l for l in out.splitlines() if l.startswith("transfer_input_files"))
        entries = [e.strip() for e in transfer_line.split("=", 1)[1].strip().split(",")]

        assert all(Path(e).is_absolute() for e in entries), entries
        assert str(jobs / "a.sub") in entries
        assert str(tmp_path / "ext.txt") in entries

    def test_default_mode_sets_no_transfer_keys(self, make_sub, capsys, monkeypatch):
        monkeypatch.setattr(submit_htcondor.shutil, "which", lambda name: "/usr/bin/python3")
        a = make_sub("a")
        assert run_cli("submit", "htcondor", "--jdl", str(a), "--mode", "manual", "--dry-run") == 0
        out = capsys.readouterr().out
        assert "should_transfer_files = NO" in out
        assert "transfer_input_files" not in out
        assert "transfer_output_files" not in out

    def test_combines_with_container(self, make_sub, capsys, monkeypatch):
        monkeypatch.setattr(submit_htcondor.shutil, "which", lambda name: "/usr/bin/python3")
        a = make_sub("a")
        code = run_cli(
            "submit", "htcondor", "--jdl", str(a), "--mode", "manual",
            "--no-shared-fs", "--container", "docker://ubuntu:22.04", "--dry-run",
        )
        assert code == 0
        out = capsys.readouterr().out
        assert "should_transfer_files = YES" in out
        assert 'container_image = "docker://ubuntu:22.04"' in out


class TestSubmitHtcondorCondorStarter:
    @pytest.mark.parametrize("flag", ["--condor-starter", "--no-condor-starter"])
    def test_forwarded(self, make_sub, capsys, monkeypatch, flag):
        monkeypatch.setattr(submit_htcondor.shutil, "which", lambda name: "/usr/bin/python3")
        a = make_sub("a")
        assert run_cli("submit", "htcondor", "--jdl", str(a), "--mode", "manual", flag, "--dry-run") == 0
        arguments = next(line for line in capsys.readouterr().out.splitlines() if line.startswith("arguments"))
        assert f" {flag}" in arguments

    def test_not_forwarded_by_default(self, make_sub, capsys, monkeypatch):
        monkeypatch.setattr(submit_htcondor.shutil, "which", lambda name: "/usr/bin/python3")
        a = make_sub("a")
        assert run_cli("submit", "htcondor", "--jdl", str(a), "--mode", "manual", "--dry-run") == 0
        arguments = next(line for line in capsys.readouterr().out.splitlines() if line.startswith("arguments"))
        assert " --condor-starter" not in arguments
        assert " --no-condor-starter" not in arguments

    @pytest.mark.parametrize("flag", ["--condor-starter", "--no-condor-starter"])
    def test_rejected_with_monitor_mode(self, make_sub, monkeypatch, flag):
        monkeypatch.setattr(submit_htcondor.shutil, "which", lambda name: "/usr/bin/python3")
        a = make_sub("a")
        assert run_cli("submit", "htcondor", "--jdl", str(a), "--mode", "monitor", flag, "--dry-run") == 125


class TestSubmitHtcondorContainer:
    def test_rejected_with_monitor_mode(self, make_sub, monkeypatch):
        monkeypatch.setattr(submit_htcondor.shutil, "which", lambda name: "/usr/bin/python3")
        a = make_sub("a")
        code = run_cli("submit", "htcondor", "--jdl", str(a), "--mode", "monitor", "--container", "docker://ubuntu", "--dry-run")
        assert code == 125

    def test_sets_container_image(self, make_sub, capsys, monkeypatch):
        monkeypatch.setattr(submit_htcondor.shutil, "which", lambda name: "/usr/bin/python3")
        a = make_sub("a")
        code = run_cli("submit", "htcondor", "--jdl", str(a), "--mode", "manual", "--container", "docker://ubuntu:22.04", "--dry-run")
        assert code == 0
        assert 'container_image = "docker://ubuntu:22.04"' in capsys.readouterr().out

    def test_absent_by_default(self, make_sub, capsys, monkeypatch):
        monkeypatch.setattr(submit_htcondor.shutil, "which", lambda name: "/usr/bin/python3")
        a = make_sub("a")
        assert run_cli("submit", "htcondor", "--jdl", str(a), "--mode", "manual", "--dry-run") == 0
        assert "container_image" not in capsys.readouterr().out

    def test_value_with_space_preserved(self, make_sub, capsys, monkeypatch):
        monkeypatch.setattr(submit_htcondor.shutil, "which", lambda name: "/usr/bin/python3")
        a = make_sub("a")
        code = run_cli("submit", "htcondor", "--jdl", str(a), "--mode", "manual", "--container", "my image.sif", "--dry-run")
        assert code == 0
        assert 'container_image = "my image.sif"' in capsys.readouterr().out

    def test_embedded_double_quote_is_doubled(self, make_sub, capsys, monkeypatch):
        monkeypatch.setattr(submit_htcondor.shutil, "which", lambda name: "/usr/bin/python3")
        a = make_sub("a")
        code = run_cli("submit", "htcondor", "--jdl", str(a), "--mode", "manual", "--container", 'weird"image', "--dry-run")
        assert code == 0
        assert 'container_image = "weird""image"' in capsys.readouterr().out


class TestSubmitHtcondorDryRunNoSideEffects:
    """--dry-run must touch nothing on disk -- it only prints the submit
    description. work_dir() (flowman/) is created lazily in run(), after the
    dry-run check, not as a side effect of building the description."""

    def test_no_workdir_created(self, make_sub, tmp_path, monkeypatch):
        monkeypatch.setattr(submit_htcondor.shutil, "which", lambda name: "/usr/bin/python3")
        monkeypatch.chdir(tmp_path)
        a = make_sub("a")
        assert run_cli("submit", "htcondor", "--jdl", str(a), "--mode", "manual", "--dry-run") == 0
        assert not (tmp_path / "flowman").exists()

    def test_no_workdir_created_no_shared_fs(self, make_sub, tmp_path, monkeypatch):
        """Same check under --no-shared-fs, whose transfer_output_files
        entry also names flowman/ -- that's just a string in the printed
        description, not a real mkdir."""
        monkeypatch.setattr(submit_htcondor.shutil, "which", lambda name: "/usr/bin/python3")
        monkeypatch.chdir(tmp_path)
        a = make_sub("a")
        code = run_cli("submit", "htcondor", "--jdl", str(a), "--mode", "manual", "--no-shared-fs", "--dry-run")
        assert code == 0
        assert not (tmp_path / "flowman").exists()


class TestSubmitHtcondorLogPaths:
    """--submit-output/--submit-error/--submit-log override where the
    submitted job's own stdout/stderr/HTCondor log land."""

    def test_defaults_under_flowman(self, make_sub, capsys, monkeypatch):
        monkeypatch.setattr(submit_htcondor.shutil, "which", lambda name: "/usr/bin/python3")
        a = make_sub("a")
        assert run_cli("submit", "htcondor", "--jdl", str(a), "--mode", "manual", "--dry-run") == 0
        out = capsys.readouterr().out
        # str(Path("flowman") / ...) uses the OS's own separator (\ on Windows).
        assert f"output = {Path('flowman') / 'submit.manual.debug'}" in out
        assert f"error = {Path('flowman') / 'submit.manual.debug'}" in out
        assert f"log = {Path('flowman') / 'submit.manual.log'}" in out

    def test_submit_output_overrides_output_and_error_default(self, make_sub, tmp_path, capsys, monkeypatch):
        """--submit-output alone overrides the default error path too, since
        error mirrors output unless --submit-error is given separately."""
        monkeypatch.setattr(submit_htcondor.shutil, "which", lambda name: "/usr/bin/python3")
        a = make_sub("a")
        out_path = tmp_path / "job.out"
        code = run_cli("submit", "htcondor", "--jdl", str(a), "--mode", "manual", "--submit-output", str(out_path), "--dry-run")
        assert code == 0
        out = capsys.readouterr().out
        assert f"output = {out_path}" in out
        assert f"error = {out_path}" in out

    def test_submit_error_independent_of_output(self, make_sub, tmp_path, capsys, monkeypatch):
        monkeypatch.setattr(submit_htcondor.shutil, "which", lambda name: "/usr/bin/python3")
        a = make_sub("a")
        out_path = tmp_path / "job.out"
        err_path = tmp_path / "job.err"
        code = run_cli(
            "submit", "htcondor", "--jdl", str(a), "--mode", "manual",
            "--submit-output", str(out_path), "--submit-error", str(err_path), "--dry-run",
        )
        assert code == 0
        out = capsys.readouterr().out
        assert f"output = {out_path}" in out
        assert f"error = {err_path}" in out

    def test_submit_log_independent(self, make_sub, tmp_path, capsys, monkeypatch):
        monkeypatch.setattr(submit_htcondor.shutil, "which", lambda name: "/usr/bin/python3")
        a = make_sub("a")
        log_path = tmp_path / "job.log"
        code = run_cli("submit", "htcondor", "--jdl", str(a), "--mode", "manual", "--submit-log", str(log_path), "--dry-run")
        assert code == 0
        out = capsys.readouterr().out
        assert f"log = {log_path}" in out
        assert f"output = {Path('flowman') / 'submit.manual.debug'}" in out

    def test_all_three_independent(self, make_sub, tmp_path, capsys, monkeypatch):
        monkeypatch.setattr(submit_htcondor.shutil, "which", lambda name: "/usr/bin/python3")
        a = make_sub("a")
        out_path = tmp_path / "job.out"
        err_path = tmp_path / "job.err"
        log_path = tmp_path / "job.log"
        code = run_cli(
            "submit", "htcondor", "--jdl", str(a), "--mode", "manual",
            "--submit-output", str(out_path), "--submit-error", str(err_path),
            "--submit-log", str(log_path), "--dry-run",
        )
        assert code == 0
        out = capsys.readouterr().out
        assert f"output = {out_path}" in out
        assert f"error = {err_path}" in out
        assert f"log = {log_path}" in out

    def test_works_with_monitor_mode(self, make_sub, tmp_path, capsys, monkeypatch):
        monkeypatch.setattr(submit_htcondor.shutil, "which", lambda name: "/usr/bin/python3")
        a = make_sub("a")
        log_path = tmp_path / "job.log"
        code = run_cli("submit", "htcondor", "--jdl", str(a), "--mode", "monitor", "--submit-log", str(log_path), "--dry-run")
        assert code == 0
        assert f"log = {log_path}" in capsys.readouterr().out


class TestSubmitHtcondorAppendPrepend:
    """-a/--append and -p/--prepend inject raw 'KEY = VALUE' submit commands.
    --append is layered on last (wins over everything, including htflow's own
    keys); --prepend is seeded first (htflow's own keys win over it)."""

    def test_append_adds_new_key(self, make_sub, capsys, monkeypatch):
        monkeypatch.setattr(submit_htcondor.shutil, "which", lambda name: "/usr/bin/python3")
        a = make_sub("a")
        code = run_cli("submit", "htcondor", "--jdl", str(a), "--mode", "manual", "-a", "request_memory", "512M", "--dry-run")
        assert code == 0
        assert "request_memory = 512M" in capsys.readouterr().out

    def test_append_short_flag(self, make_sub, capsys, monkeypatch):
        monkeypatch.setattr(submit_htcondor.shutil, "which", lambda name: "/usr/bin/python3")
        a = make_sub("a")
        code = run_cli("submit", "htcondor", "--jdl", str(a), "--mode", "manual", "--append", "request_memory", "512M", "--dry-run")
        assert code == 0
        assert "request_memory = 512M" in capsys.readouterr().out

    def test_append_overrides_htflow_own_key(self, make_sub, capsys, monkeypatch):
        """batch_name is computed by htflow itself -- --append still wins."""
        monkeypatch.setattr(submit_htcondor.shutil, "which", lambda name: "/usr/bin/python3")
        a = make_sub("a")
        code = run_cli("submit", "htcondor", "--jdl", str(a), "--mode", "manual", "-a", "batch_name", "custom-name", "--dry-run")
        assert code == 0
        out = capsys.readouterr().out
        assert "batch_name = custom-name" in out
        assert "flowman-manual" not in out

    def test_append_overrides_mode_default(self, make_sub, capsys, monkeypatch):
        """universe comes from MODE_DEFAULTS, applied before --append -- still overridden."""
        monkeypatch.setattr(submit_htcondor.shutil, "which", lambda name: "/usr/bin/python3")
        a = make_sub("a")
        code = run_cli("submit", "htcondor", "--jdl", str(a), "--mode", "manual", "-a", "universe", "docker", "--dry-run")
        assert code == 0
        assert "universe = docker" in capsys.readouterr().out

    def test_append_repeatable(self, make_sub, capsys, monkeypatch):
        monkeypatch.setattr(submit_htcondor.shutil, "which", lambda name: "/usr/bin/python3")
        a = make_sub("a")
        code = run_cli(
            "submit", "htcondor", "--jdl", str(a), "--mode", "manual",
            "-a", "request_memory", "512M", "-a", "request_disk", "1G", "--dry-run",
        )
        assert code == 0
        out = capsys.readouterr().out
        assert "request_memory = 512M" in out
        assert "request_disk = 1G" in out

    def test_append_same_key_twice_last_wins(self, make_sub, capsys, monkeypatch):
        monkeypatch.setattr(submit_htcondor.shutil, "which", lambda name: "/usr/bin/python3")
        a = make_sub("a")
        code = run_cli(
            "submit", "htcondor", "--jdl", str(a), "--mode", "manual",
            "-a", "rank", "1", "-a", "rank", "2", "--dry-run",
        )
        assert code == 0
        out = capsys.readouterr().out
        assert "rank = 2" in out
        assert "rank = 1" not in out

    def test_prepend_adds_new_key(self, make_sub, capsys, monkeypatch):
        monkeypatch.setattr(submit_htcondor.shutil, "which", lambda name: "/usr/bin/python3")
        a = make_sub("a")
        code = run_cli("submit", "htcondor", "--jdl", str(a), "--mode", "manual", "-p", "request_disk", "1G", "--dry-run")
        assert code == 0
        assert "request_disk = 1G" in capsys.readouterr().out

    def test_prepend_short_flag(self, make_sub, capsys, monkeypatch):
        monkeypatch.setattr(submit_htcondor.shutil, "which", lambda name: "/usr/bin/python3")
        a = make_sub("a")
        code = run_cli("submit", "htcondor", "--jdl", str(a), "--mode", "manual", "--prepend", "request_disk", "1G", "--dry-run")
        assert code == 0
        assert "request_disk = 1G" in capsys.readouterr().out

    def test_prepend_loses_to_htflow_own_key(self, make_sub, capsys, monkeypatch):
        """universe is set by MODE_DEFAULTS after --prepend is seeded -- the
        default wins."""
        monkeypatch.setattr(submit_htcondor.shutil, "which", lambda name: "/usr/bin/python3")
        a = make_sub("a")
        code = run_cli("submit", "htcondor", "--jdl", str(a), "--mode", "manual", "-p", "universe", "docker", "--dry-run")
        assert code == 0
        assert "universe = vanilla" in capsys.readouterr().out

    def test_append_wins_over_prepend_for_same_key(self, make_sub, capsys, monkeypatch):
        monkeypatch.setattr(submit_htcondor.shutil, "which", lambda name: "/usr/bin/python3")
        a = make_sub("a")
        code = run_cli(
            "submit", "htcondor", "--jdl", str(a), "--mode", "manual",
            "-p", "rank", "5", "-a", "rank", "10", "--dry-run",
        )
        assert code == 0
        out = capsys.readouterr().out
        assert "rank = 10" in out
        assert "rank = 5" not in out

    def test_absent_by_default(self, make_sub, capsys, monkeypatch):
        monkeypatch.setattr(submit_htcondor.shutil, "which", lambda name: "/usr/bin/python3")
        a = make_sub("a")
        code = run_cli("submit", "htcondor", "--jdl", str(a), "--mode", "manual", "--dry-run")
        assert code == 0
        assert "request_memory" not in capsys.readouterr().out


# ---------------------------------------------------------------------------
# cleanup
# ---------------------------------------------------------------------------

class TestCleanup:
    def test_no_directory_exits_success(self, tmp_path, monkeypatch):
        monkeypatch.chdir(tmp_path)
        assert run_cli("cleanup") == 0

    def test_no_directory_prints_message(self, tmp_path, monkeypatch, capsys):
        monkeypatch.chdir(tmp_path)
        run_cli("cleanup")
        assert "Nothing to clean up" in capsys.readouterr().out

    def test_removes_directory(self, tmp_path, monkeypatch):
        monkeypatch.chdir(tmp_path)
        (tmp_path / "flowman").mkdir()
        run_cli("cleanup")
        assert not (tmp_path / "flowman").exists()

    def test_removes_state_file(self, tmp_path, monkeypatch):
        monkeypatch.chdir(tmp_path)
        flowman = tmp_path / "flowman"
        flowman.mkdir()
        (flowman / "manual.state").write_text("*** FINISHED 1234.0 a.sub\n")
        run_cli("cleanup")
        assert not flowman.exists()

    def test_locked_exits_engine_active(self, tmp_path, monkeypatch):
        monkeypatch.chdir(tmp_path)
        flowman = tmp_path / "flowman"
        flowman.mkdir()
        lock_file = flowman / "flowman.lock"
        lock_file.touch()
        fp = open(lock_file, "w")
        lock_exclusive_nonblocking(fp)
        try:
            assert run_cli("cleanup") == 75
        finally:
            unlock(fp)
            fp.close()

    def test_live_starter_exits_engine_active(self, tmp_path, monkeypatch):
        """A run that died uncleanly leaves starters using flowman/ a while"""
        monkeypatch.chdir(tmp_path)
        node_dir = tmp_path / "flowman" / "nodes" / "0"
        node_dir.mkdir(parents=True)
        # A process standing in for the starter
        with subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"]) as proc:
            write_pid_file(node_dir / "starter.pid", proc.pid)
            assert run_cli("cleanup") == 75
            proc.kill()
        assert (node_dir / "starter.pid").exists()

    def test_other_hosts_starter_does_not_block(self, tmp_path, monkeypatch, caplog):
        monkeypatch.chdir(tmp_path)
        node_dir = tmp_path / "flowman" / "nodes" / "0"
        node_dir.mkdir(parents=True)
        (node_dir / "starter.pid").write_text("4242 1.0 elsewhere.example\n")
        # Not through run_cli(), whose --no-log would hide the warning
        caplog.set_level(logging.WARNING, logger=cleanup.__name__)
        cleanup.run(argparse.Namespace())
        assert "condor_starter 4242, left by an earlier run on host elsewhere.example" in caplog.text
        assert not (tmp_path / "flowman").exists()

    def test_dead_starter_does_not_block(self, tmp_path, monkeypatch):
        monkeypatch.chdir(tmp_path)
        node_dir = tmp_path / "flowman" / "nodes" / "0"
        node_dir.mkdir(parents=True)
        (node_dir / "starter.pid").write_text("garbage\n")
        assert run_cli("cleanup") == 0
        assert not (tmp_path / "flowman").exists()


class TestModeFlags:
    """htflow.commands._mode_flags: one check shared by execute and submit"""

    FLAGS = (
        ModeFlag("opt", "--opt", frozenset({"manual"})),
        ModeFlag("switch", "--switch", frozenset({"manual", "future"}), default=False),
    )

    def _misplaced(self, mode, **given):
        args = argparse.Namespace(opt=None, switch=False)
        for k, v in given.items():
            setattr(args, k, v)
        return [f.option for f in misplaced_flags(args, mode, self.FLAGS)]

    def test_defaults_never_misplaced(self):
        assert self._misplaced("monitor") == []

    def test_given_flag_misplaced_in_other_mode(self):
        assert self._misplaced("monitor", opt="x", switch=True) == ["--opt", "--switch"]

    def test_given_flag_accepted_in_its_modes(self):
        assert self._misplaced("manual", opt="x", switch=True) == []
        assert self._misplaced("future", switch=True) == []

    def test_false_negation_counts_as_given(self):
        """--no-x stores False, which differs from a None default"""
        assert self._misplaced("monitor", opt=False) == ["--opt"]

    def test_empty_string_counts_as_not_given(self):
        """`--container "$UNSET"` was always accepted with any mode"""
        assert self._misplaced("monitor", opt="") == []

    def test_empty_container_accepted_with_monitor_mode(self, make_sub, monkeypatch):
        monkeypatch.setattr(submit_htcondor.shutil, "which", lambda name: "/usr/bin/python3")
        a = make_sub("a")
        assert run_cli("submit", "htcondor", "--jdl", str(a), "--mode", "monitor", "--container", "", "--dry-run") == 0

    def test_reject_exits_125(self):
        args = argparse.Namespace(opt="x", switch=False)
        with pytest.raises(SystemExit) as e:
            reject_misplaced_flags(args, "monitor", self.FLAGS)
        assert e.value.code == 125
