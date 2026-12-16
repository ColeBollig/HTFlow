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
import re
import sys
import shutil
import subprocess
import pytest
from pathlib import Path

from htflow.utils.naming import hash_name

# htcondor only publishes Linux wheels. On platforms where it isn't installed
# (e.g. macOS CI), inject a minimal stub so that test collection and the
# dataflow logic work correctly without the real package.
try:
    import htcondor2
    _HTCONDOR2_SOURCE = f"REAL package ({htcondor2.__file__})"
    _HTCONDOR2_IS_REAL = True
except ImportError:
    from unittest.mock import MagicMock
    _HTCONDOR2_IS_REAL = False

    class _Submit:
        """Minimal stand-in for htcondor2.Submit that parses key=value pairs."""

        def __init__(self, source):
            self._data = {}
            if isinstance(source, dict):
                for key, value in source.items():
                    self._data[key.lower()] = str(value)
            else:
                for line in source.splitlines():
                    line = line.strip()
                    if "=" in line and not line.startswith("#"):
                        key, _, value = line.partition("=")
                        self._data[key.strip().lower()] = value.strip()

        def get(self, key: str):
            return self._data.get(key.lower())

        def expand(self, key: str):
            return self._data.get(key.lower(), "")

        def __setitem__(self, key: str, value: str):
            self._data[key.lower()] = value

        def setSubmitMethod(self, method):
            pass

        def __str__(self):
            return "\n".join(f"{k} = {v}" for k, v in self._data.items())

    _mock = MagicMock()
    _mock.Submit = _Submit
    _mock.param = {}  # No configuration: every setting is undefined
    sys.modules["htcondor2"] = _mock
    _HTCONDOR2_SOURCE = "MOCK stub (real htcondor2 package not installed)"

# Bind the module-level name in both branches above (the mock is only
# registered into sys.modules, not this module's namespace).
import htcondor2

# classad2 is the same story -- htflow.engines.monitor and
# htflow.engines.manual import it unconditionally, so merely importing either
# module -- even just to reference a constant, as test_submit.py does --
# breaks collection on a platform without the real package.
try:
    import classad2
    _CLASSAD2_SOURCE = f"REAL package ({classad2.__file__})"
    _CLASSAD2_IS_REAL = True
except ImportError:
    from unittest.mock import MagicMock

    class _ExprTree:
        """Minimal stand-in for classad2.ExprTree: just its source text."""

        def __init__(self, text: str):
            self._text = text

        def __str__(self):
            return self._text

    def _parse_value(value: str):
        if value.lower() in ("true", "false"):
            return value.lower() == "true"
        try:
            return int(value)
        except ValueError:
            pass
        if len(value) >= 2 and value.startswith('"') and value.endswith('"'):
            return value[1:-1].replace('\\"', '"')
        return value

    class _ClassAd:
        """Minimal stand-in for classad2.ClassAd on old-format ads:
        case-insensitive lookup, and printOld() writing back each attribute's
        source text under the name it was first given."""

        def __init__(self, input=None):
            self._attrs = {}  # lowercased name -> (name, source text)
            for name, value in (input or {}).items():
                self[name] = value

        def _set(self, name: str, text: str):
            self._attrs[name.lower()] = (self._attrs.get(name.lower(), (name,))[0], text)

        def __setitem__(self, name: str, value):
            if isinstance(value, _ExprTree):
                text = str(value)
            elif isinstance(value, bool):
                text = "true" if value else "false"
            elif isinstance(value, str):
                # Old ClassAd format escapes only quotes: a Windows path's
                # backslashes stay as they are
                text = '"' + value.replace('"', '\\"') + '"'
            else:
                text = str(value)
            self._set(name, text)

        def __getitem__(self, name: str):
            return _parse_value(self._attrs[name.lower()][1])

        def __contains__(self, name: str):
            return name.lower() in self._attrs

        def __len__(self):
            return len(self._attrs)

        def get(self, name: str, default=None):
            return self[name] if name in self else default

        def printOld(self) -> str:
            return "".join(f"{name} = {text}\n" for name, text in self._attrs.values())

    def _parse_lines(lines) -> _ClassAd:
        ad = _ClassAd()
        for line in lines:
            name, sep, value = line.partition("=")
            if sep:
                ad._set(name.strip(), value.strip())
        return ad

    def _parseOne(text: str) -> _ClassAd:
        """Minimal stand-in for classad2.parseOne on old-format ads: every
        `name = value` line is merged into one ad, the last value winning."""
        return _parse_lines(text.splitlines())

    def _parseNext(text: str):
        """Minimal stand-in for classad2.parseNext on old-format ads: the
        first block of lines after any leading blank lines, ending at the
        next blank line; None if there is no such block."""
        block = []
        for line in text.splitlines():
            if not line.strip():
                if block:
                    break
                continue
            block.append(line)
        ad = _parse_lines(block)
        return ad if len(ad) else None

    _classad2_mock = MagicMock()
    _classad2_mock.ClassAd = _ClassAd
    _classad2_mock.ExprTree = _ExprTree
    _classad2_mock.parseOne = _parseOne
    _classad2_mock.parseNext = _parseNext
    sys.modules["classad2"] = _classad2_mock
    _CLASSAD2_SOURCE = "MOCK stub (real classad2 package not installed)"
    _CLASSAD2_IS_REAL = False


def pytest_report_header(config):
    """Print whether tests are running against the real htcondor2/classad2
    bindings or the fallback mocks, so this is obvious in any pytest run's
    output."""
    return [
        f"htcondor2 bindings: {_HTCONDOR2_SOURCE}",
        f"classad2 bindings: {_CLASSAD2_SOURCE}",
    ]


# ---------------------------------------------------------------------------
# HTCondor Schedd availability -- gates tests/test_monitor.py
# ---------------------------------------------------------------------------
#
# Set HTFLOW_REQUIRE_CONDOR=1 (or true/yes/on) to turn "no Schedd found" into
# a hard FAILURE instead of a SKIP. Local development defaults to skipping so
# the suite still runs without HTCondor installed; CI sets the env var so a
# missing Schedd can never silently skip these tests instead of running them.
HTFLOW_REQUIRE_CONDOR = os.environ.get("HTFLOW_REQUIRE_CONDOR", "").strip().lower() in ("1", "true", "yes", "on")

# Fixed, grep-able marker embedded in every Schedd-related skip reason, so it's
# unambiguous (in output, and to the pytest_terminal_summary hook below) which
# skips are "no HTCondor here" versus anything else.
CONDOR_SKIP_MARKER = "HTCONDOR-SKIP"

_condor_schedd_probed = False
_condor_schedd_result = (False, "not probed yet")


def _probe_condor_schedd():
    """Check once per test session whether a live, reachable HTCondor Schedd
    exists on localhost. Cached after the first call. Returns (available, detail)."""
    global _condor_schedd_probed, _condor_schedd_result
    if _condor_schedd_probed:
        return _condor_schedd_result

    _condor_schedd_probed = True

    if not _HTCONDOR2_IS_REAL:
        _condor_schedd_result = (False, "htcondor2 is not installed (using the mock stub)")
        return _condor_schedd_result

    try:
        schedd = htcondor2.Schedd()
        # constraint="false" matches nothing, so this is cheap regardless of
        # queue size -- but it still forces a real round trip to the daemon,
        # which is exactly what proves it's alive and reachable.
        schedd.query(constraint="false", limit=0)
    except Exception as e:
        _condor_schedd_result = (False, f"{type(e).__name__}: {e}")
    else:
        _condor_schedd_result = (True, None)

    return _condor_schedd_result


@pytest.fixture
def condor_schedd():
    """Require a live, reachable HTCondor Schedd on localhost; returns the
    connected htcondor2.Schedd().

    By default, a test using this fixture is SKIPPED when no Schedd is found
    (so the suite still runs on a machine without HTCondor). Set
    HTFLOW_REQUIRE_CONDOR=1 to make a missing Schedd a hard FAILURE instead --
    this is what CI uses to assert these tests actually ran.
    """
    available, detail = _probe_condor_schedd()
    if not available:
        reason = f"{CONDOR_SKIP_MARKER}: no reachable HTCondor Schedd found ({detail})"
        if HTFLOW_REQUIRE_CONDOR:
            pytest.fail(f"{reason} -- HTFLOW_REQUIRE_CONDOR is set, treating this as a failure")
        pytest.skip(reason)

    return htcondor2.Schedd()


# ---------------------------------------------------------------------------
# Local condor_starter availability -- gates tests/test_manual_starter.py
# ---------------------------------------------------------------------------

@pytest.fixture(autouse=True)
def _manual_engine_without_condor_starter(request, monkeypatch):
    """ManualEngine launches nodes through the local condor_starter whenever
    one is found (htflow.engines.manual._find_starter()). Force its direct-
    subprocess fallback for every test that doesn't explicitly request
    real_condor_starter, so ManualEngines created *in this test process*
    behave identically with or without HTCondor installed on the host.

    This can't reach an `htflow execute manual` running inside a real
    HTCondor job -- e.g. the inner engine of test_submit.py's and
    test_dagman.py's live `submit htcondor --mode manual` tests -- which, on
    an execute node with HTCondor, launches its nodes through nested
    condor_starters by default, as it would for a real user."""
    if "real_condor_starter" in request.fixturenames:
        return
    from htflow.engines import manual
    monkeypatch.setattr(manual, "_find_starter", lambda: None)
    # Tests faking a starter expect it to be used, even when run as root
    monkeypatch.setattr(manual, "_running_as_root", lambda: False)


@pytest.fixture
def real_condor_starter():
    """Require a usable local condor_starter (found the same way ManualEngine
    finds it); returns its path.

    Also requires the real htcondor2/classad2 bindings: Cleanup() sends
    each starter its shutdown command from a child Python process that
    imports them, so with only the mock stubs (e.g. HTCondor's tools on
    PATH but its bindings not on PYTHONPATH) every clean shutdown would fail
    and fall back to killing the starter.

    Skips when either is missing, or fails under HTFLOW_REQUIRE_CONDOR=1 --
    exactly like condor_schedd.
    """
    from htflow.engines import manual
    if not (_HTCONDOR2_IS_REAL and _CLASSAD2_IS_REAL):
        starter, detail = None, "htcondor2/classad2 are not installed (using the mock stubs)"
    else:
        starter = manual._find_starter()
        detail = "needs condor_submit on PATH and a valid STARTER setting"
    if starter is None:
        reason = f"{CONDOR_SKIP_MARKER}: no usable local condor_starter found ({detail})"
        if HTFLOW_REQUIRE_CONDOR:
            pytest.fail(f"{reason} -- HTFLOW_REQUIRE_CONDOR is set, treating this as a failure")
        pytest.skip(reason)

    return starter


def pytest_collection_modifyitems(config, items):
    """Auto-tag every test along four axes: kind (unit/regression/integration),
    liveness (live), backend (condor), and speed (fast/slow).

    - Any test using condor_schedd (directly or transitively) gets `live`,
      `integration`, `condor`, and `slow` -- it needs a real Schedd, and a
      real backend daemon round trip is never sub-10s.
    - Any test using real_condor_starter gets `live`, `integration`,
      `condor`, and `slow` -- it needs a real local HTCondor installation,
      and runs real jobs (some waiting on them to start or shut down).
    - Everything else defaults to `unit` and `fast` unless already marked
      otherwise by hand (e.g. @pytest.mark.regression).
    """
    KIND_MARKERS = {"unit", "regression", "integration"}
    SPEED_MARKERS = {"fast", "slow"}

    for item in items:
        fixturenames = getattr(item, "fixturenames", ())
        if "condor_schedd" in fixturenames or "real_condor_starter" in fixturenames:
            item.add_marker(pytest.mark.live)
            item.add_marker(pytest.mark.integration)
            item.add_marker(pytest.mark.condor)
            item.add_marker(pytest.mark.slow)

        existing = {m.name for m in item.iter_markers()}
        if not existing & KIND_MARKERS:
            item.add_marker(pytest.mark.unit)
        if not existing & SPEED_MARKERS:
            item.add_marker(pytest.mark.fast)


def pytest_terminal_summary(terminalreporter, exitstatus, config):
    """Print a loud, hard-to-miss banner if any HTCondor-Schedd-gated test was
    skipped -- visible in every plain `pytest` run, not just -v/-ra ones."""
    skipped = terminalreporter.stats.get("skipped", [])
    condor_skips = [r for r in skipped if CONDOR_SKIP_MARKER in str(getattr(r, "longrepr", ""))]

    if not condor_skips:
        return

    terminalreporter.write_sep("=", "HTCondor Schedd tests SKIPPED", red=True, bold=True)
    terminalreporter.write_line(
        f"{len(condor_skips)} test(s) requiring a live HTCondor Schedd were SKIPPED "
        f"-- no reachable Schedd was found on this host.",
        red=True, bold=True,
    )
    terminalreporter.write_line(
        "Set HTFLOW_REQUIRE_CONDOR=1 to make this a hard FAILURE instead of a skip "
        "(this is what CI uses to guarantee these tests actually run)."
    )
    terminalreporter.write_sep("=", red=True, bold=True)


@pytest.fixture
def tmp_path(request):
    """Override pytest's built-in tmp_path: use tests/execution/<Class>__<test>/ so
    per-test logs are easy to inspect after a run. The directory is wiped at the
    START of each test (not at teardown) so artifacts are preserved on failure."""
    tests_dir = Path(__file__).parent
    cls  = (request.cls.__name__ + "__") if request.cls else ""
    name = re.sub(r"[^\w]", "_", cls + request.node.name)
    path = tests_dir / "execution" / name
    if path.exists():
        shutil.rmtree(path)
    path.mkdir(parents=True)
    if os.name == "nt":
        # Vanilla-universe jobs on Windows each run as their own dynamic
        # condor-slotN_M account, so a file one job creates (e.g. a shared
        # exec.log) is unwritable by the next job unless the directory
        # grants inheritable access to everyone.
        subprocess.run(["icacls", str(path), "/grant", "Everyone:(OI)(CI)M"],
                       check=True, stdout=subprocess.DEVNULL)
    return path


@pytest.fixture
def node_name():
    """HTCondorDataFlow.generate() names each node via htflow.utils.naming.hash_name —
    the sha256 hex digest of the exact JDL path it was given, truncated to
    ExecutionConfig.node_name_length hex characters (default: the full 64).
    Tests use this fixture directly instead of hardcoding hashes."""
    return hash_name


@pytest.fixture
def make_sub(tmp_path):
    def _make(name, *, inputs=None, outputs=None, extra=""):
        lines = ["executable = example.sh"]
        if inputs:
            lines.append(f"transfer_input_files = {','.join(inputs)}")
        if outputs:
            lines.append(f"transfer_output_files = {','.join(outputs)}")
        if extra:
            lines.append(extra)
        lines.append("queue")
        p = tmp_path / f"{name}.sub"
        p.write_text("\n".join(lines) + "\n")
        return p
    return _make
