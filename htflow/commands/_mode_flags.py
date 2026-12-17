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

"""Flags that only apply to some engine modes, checked the same way by every
command that takes a mode (`execute ENGINE`, `submit htcondor --mode MODE`),
and the arguments for the engine flags both of them accept."""

from __future__ import annotations

import argparse
import logging
import sys
from dataclasses import dataclass
from typing import Any, FrozenSet, Iterable, List

from htflow.exit_codes import EXIT_SETUP_FAILURE

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class ModeFlag:
    """A flag (stored at args.<dest>) that only applies to the engine modes
    in `modes`; given with any other mode, the command is rejected."""
    dest: str
    option: str               # as named in error messages, e.g. "--[no-]condor-starter"
    modes: FrozenSet[str]
    default: Any = None       # args.<dest> when the flag isn't given


# Flags of the engine itself, accepted by both `execute` and `submit`
ENGINE_MODE_FLAGS = (
    ModeFlag("condor_starter", "--[no-]condor-starter", frozenset({"manual"})),
)


class _NegateAction(argparse.Action):
    """--x enables, --no-x disables (condor_watch_q's flag pattern)"""

    def __call__(self, parser, args, values, option_string=None):
        setattr(args, self.dest, not option_string.lstrip("-").startswith("no-"))


def add_condor_starter_argument(parser: argparse.ArgumentParser, scope: str) -> None:
    """Add --condor-starter/--no-condor-starter (dest condor_starter, default
    None) to parser; scope names what it applies to in the help text"""
    parser.add_argument(
        "--condor-starter",
        "--no-condor-starter",
        dest="condor_starter",
        action=_NegateAction,
        nargs=0,
        default=None,
        help=(
            f"{scope} only. Enable/disable launching nodes through a local "
            "condor_starter, which honors more of each JDL than launching its "
            "executable directly. Default: enabled when one is found; "
            "--condor-starter makes it an error if none is"
        ),
    )


def _given(value: Any, default: Any) -> bool:
    """Whether a flag's value means it was given: anything but its default
    -- so a --no-x negation storing False against a None default counts --
    except an empty string (e.g. `--container "$UNSET"`), which every
    command treats as not given."""
    return value != default and value != ""


def misplaced_flags(args: argparse.Namespace, mode: str, flags: Iterable[ModeFlag]) -> List[ModeFlag]:
    """The flags given in args that don't apply to mode"""
    return [f for f in flags if mode not in f.modes and _given(getattr(args, f.dest, f.default), f.default)]


def reject_misplaced_flags(args: argparse.Namespace, mode: str, flags: Iterable[ModeFlag]) -> None:
    """Exit with EXIT_SETUP_FAILURE, naming each one, if any flag given in
    args doesn't apply to mode"""
    misplaced = misplaced_flags(args, mode, flags)
    for f in misplaced:
        logger.error("%s only applies to mode %s, not '%s'",
                     f.option, " or ".join(f"'{m}'" for m in sorted(f.modes)), mode)
    if misplaced:
        sys.exit(EXIT_SETUP_FAILURE)
