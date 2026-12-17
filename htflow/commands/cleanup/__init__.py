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
import logging
import shutil
import sys

from htflow.engines.engine import Engine
from htflow.exit_codes import EXIT_ENGINE_ACTIVE
from htflow.utils.filelock import lock_exclusive_nonblocking
from htflow.utils.starters import foreign_starters, live_starters

logger = logging.getLogger(__name__)


def add_parser(name: str, subparsers: argparse._SubParsersAction, common_parser: argparse.ArgumentParser) -> argparse.ArgumentParser:
    """Register the cleanup subcommand. No --jdl/--dir/etc — cleanup doesn't build a dataflow."""
    return subparsers.add_parser(
        name,
        formatter_class=argparse.RawTextHelpFormatter,
        help="Remove the engine working directory (flowman/)",
    )


def run(args: argparse.Namespace) -> None:
    workdir = Engine.work_dir()
    if not workdir.exists():
        print("Nothing to clean up (no flowman/ directory found).")
        return

    lock_fp = None
    if Engine.lock_file().exists():
        try:
            lock_fp = open(Engine.lock_file(), "w")
            lock_exclusive_nonblocking(lock_fp)
        except BlockingIOError:
            if lock_fp:
                lock_fp.close()
            logger.error("Cannot clean up: an engine is currently running.")
            sys.exit(EXIT_ENGINE_ACTIVE)

    # Starters outlive a run that died without cleaning up, until they notice
    live = live_starters(workdir / "nodes")
    if live:
        if lock_fp:
            lock_fp.close()
        logger.error("Cannot clean up: condor_starters left by an earlier run are still shutting down "
                     "(pid %s). Try again shortly.", ", ".join(str(pid) for _, pid in live))
        sys.exit(EXIT_ENGINE_ACTIVE)

    for _, pid, host in foreign_starters(workdir / "nodes"):
        logger.warning("Cannot tell whether condor_starter %d, left by an earlier run on host %s, is still running: "
                       "cleaning up regardless", pid, host)

    shutil.rmtree(workdir)
    if lock_fp:
        lock_fp.close()
    print("Cleaned up flowman/ directory.")
