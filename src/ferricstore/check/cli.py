"""The command line of the checker."""

from __future__ import annotations

import argparse
import sys
from collections.abc import Sequence
from pathlib import Path

from ferricstore.check.flows import find_flows
from ferricstore.check.report import as_json, as_text, count_errors
from ferricstore.check.rules import check
from ferricstore.check.source import BadInputError, Project

_DESCRIPTION = """\
Finds mistakes in FerricFlow workflow code. It reads the code and never runs it, and it needs
no server. It shows each workflow: compare that with what you want it to do.

Give it the whole project: a handler or signal in a file that it does not see is missing for it.
"""
_ENDING = """\
comments in the code:
  # flow: external           the state on this line is left by a signal or another program
  # flow: ignore FLOW003     do not tell this about this line

exit code: 0 no errors (there may be warnings and recommendations), 1 errors,
           2 a path or file that cannot be read
"""


def main(arguments: Sequence[str] | None = None) -> int:
    """Run the command and return its exit code."""
    parser = argparse.ArgumentParser(
        prog="python -m ferricstore.check",
        description=_DESCRIPTION,
        epilog=_ENDING,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("paths", nargs="+", type=Path, metavar="PATH", help="a file or a folder")
    parser.add_argument("--json", action="store_true", help="write JSON, for programs")
    parser.add_argument(
        "--external",
        action="append",
        default=[],
        metavar="STATE",
        help="a state that a signal or another program leaves; can be given more than once",
    )
    options = parser.parse_args(arguments)
    try:
        report = check(find_flows(Project.read(options.paths)), options.external)
    except BadInputError as error:
        sys.stderr.write(f"{error}\n")
        return 2
    except RecursionError:
        sys.stderr.write("the code of a workflow is nested too deeply to be read\n")
        return 2
    sys.stdout.write(f"{as_json(report) if options.json else as_text(report)}\n")
    return 1 if count_errors(report) else 0
