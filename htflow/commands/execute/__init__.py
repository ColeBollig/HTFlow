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

from __future__ import annotations

import argparse
import importlib
import inspect
import logging
import signal
import sys
import textwrap
import time
from contextlib import contextmanager
from typing import Optional

from htflow.commands._mode_flags import ENGINE_MODE_FLAGS, add_condor_starter_argument, reject_misplaced_flags
from htflow.config import DEFAULT_MAX_ACTIVE_NODES
from htflow.dataflow import HTCondorDataFlow
from htflow.engines.engine import Engine, EngineExecutionError, EngineSetupError
from htflow.exit_codes import EXIT_SETUP_FAILURE, EXIT_ENGINE_ACTIVE

logger = logging.getLogger(__name__)


def _load_engine(name: str) -> type:
    """Dynamically load an Engine subclass by name or fully qualified path.

    Short name (e.g. "manual"):
        Imports htflow.engines.<name> and returns the first concrete Engine subclass found.
    """
    try:
        logger.debug("Attempting to dynamically load htflow.engines.%s", name)
        module = importlib.import_module(f"htflow.engines.{name}")
        candidates = [
            cls for _, cls in inspect.getmembers(module, inspect.isclass)
            if issubclass(cls, Engine) and cls is not Engine and not inspect.isabstract(cls)
        ]
        if not candidates:
            raise ImportError(f"No concrete Engine subclass found in htflow.engines.{name}")

        if logger.isEnabledFor(logging.DEBUG):
            logger.debug("Dynamically loaded class candidates:")
            for i, c in enumerate(candidates):
                logger.debug("\t[%2d] %s", i, c.__name__)

        cls = candidates[0]
    except ModuleNotFoundError as e:
        raise ImportError(str(e)) from e

    if not (isinstance(cls, type) and issubclass(cls, Engine)):
        raise TypeError(f"'{name}' does not resolve to an Engine subclass")

    logger.debug("Selected dynamically loaded class: %s", cls.__name__)

    return cls


def add_parser(name: str, subparsers: argparse._SubParsersAction, common_parser: argparse.ArgumentParser) -> argparse.ArgumentParser:
    """Register the execute subcommand"""
    exec_p = subparsers.add_parser(
        name,
        parents=[common_parser],
        formatter_class=argparse.RawTextHelpFormatter,
        help="Execute the workflow using an engine",
    )
    exec_p.add_argument(
        "engine",
        choices=[
            "manual",
            "monitor",
        ],
        help=textwrap.dedent(
            """
            Engine types:
                manual  - Manually spawn/execute dataflow tasks
                monitor - Submit dataflow tasks to a local HTCondor Schedd and monitor them
            """
        ),
    )
    exec_p.add_argument(
        "--interval",
        type=float,
        default=1.0,
        metavar="SECONDS",
        help="Polling interval in seconds (default: 1.0)"
    )
    exec_p.add_argument(
        "--max-active-nodes",
        dest="max_active_nodes",
        type=int,
        default=DEFAULT_MAX_ACTIVE_NODES,
        metavar="N",
        help=(
            "Maximum number of nodes actively executing at once, applied by "
            "every engine (default: %(default)s). -1 = unlimited, "
            "0 = execute no nodes, N = limit to N"
        ),
    )
    add_condor_starter_argument(exec_p, "manual engine")
    return exec_p


# Signals that interrupt a run: each cleans up the engine, then exits
INTERRUPT_SIGNALS = (signal.SIGINT, signal.SIGTERM)


def install_handlers(handler) -> list:
    """Install handler for each of INTERRUPT_SIGNALS, except any htflow was
    started with ignored (e.g. SIGINT for a background job of a
    non-interactive shell) -- whoever started it asked for those to be
    ignored. Returns the signals handled."""
    installed = []
    for signum in INTERRUPT_SIGNALS:
        if signal.getsignal(signum) is signal.SIG_IGN:
            logger.debug("Leaving signal %d ignored, as htflow was started", signum)
            continue
        signal.signal(signum, handler)
        installed.append(signum)
    return installed


class _Interrupts:
    """Interrupt handling for run(): stops the engine's running tasks exactly
    once, however many signals arrive or whatever goes wrong."""

    def __init__(self) -> None:
        self.engine: Optional[Engine] = None
        self._stopping = False
        self._deferring = False
        self._finished = False
        self._pending: Optional[int] = None

    def finished(self) -> None:
        """The run is over (Terminate() returned its exit code), so there is
        nothing left to interrupt: a late signal mustn't replace that code"""
        self._finished = True

    def handle(self, signum, frame) -> None:
        """Signal handler"""
        if self._finished:
            logger.debug("Run already finished: ignoring signal %d", signum)
            return
        if self._stopping:
            # Re-entered from inside Cleanup(), which a starter's clean
            # shutdown makes slow: exiting here would abandon what it hasn't
            # stopped yet, so let it finish.
            logger.warning("Already cleaning up: ignoring signal %d", signum)
            return
        if self._deferring:
            self._pending = signum
            # Let the engine stop launching further tasks
            if self.engine is not None:
                self.engine.interrupt_pending = True
            return
        self._interrupt()

    @contextmanager
    def deferred(self):
        """Hold off interrupts until the block finishes -- e.g. while
        launching tasks, so none is started but missed by Cleanup(). An
        interrupt held off is acted on even if the block raises: the error
        is logged, and the interrupt wins."""
        self._deferring = True
        try:
            yield
        except Exception:
            if self._pending is None:
                raise
            logger.exception("Error while launching tasks after being interrupted")
        finally:
            self._deferring = False
        if self._pending is not None:
            self._interrupt()

    def cleanup(self) -> None:
        """Stop the engine's running tasks, unless that already happened"""
        if self._stopping or self.engine is None:
            return
        self._stopping = True
        self.engine.Cleanup()

    def _interrupt(self) -> None:
        self.cleanup()
        logger.info("Interrupted — cleaned up.")
        sys.exit(1)


def run(df: HTCondorDataFlow, args: argparse.Namespace) -> None:
    reject_misplaced_flags(args, args.engine, ENGINE_MODE_FLAGS)

    try:
        engine_cls = _load_engine(args.engine)
    except (ImportError, TypeError) as e:
        logger.error("could not load engine '%s': %s", args.engine, e)
        sys.exit(EXIT_SETUP_FAILURE)

    dag = df.generate()
    interrupts = _Interrupts()

    install_handlers(interrupts.handle)

    try:
        interrupts.engine = engine_cls(dag, config=df.config)
    except EngineExecutionError as e:
        logger.error("Engine startup failed: %s", e)
        sys.exit(EXIT_ENGINE_ACTIVE)
    except EngineSetupError as e:
        logger.error("Engine startup failed: %s", e)
        sys.exit(EXIT_SETUP_FAILURE)

    engine = interrupts.engine
    engine.Recover()
    engine.Bootstrap()

    while (ec := engine.Terminate()) is None:
        with interrupts.deferred():
            engine.Execute()
        engine.Update()

        time.sleep(args.interval)
    interrupts.finished()

    sys.exit(ec)
