"""
Filters the report of JET, read from the standard input or the given files. A report is printed if it is in a file of
this package, and isn't disabled by a NOJET directive. Lists each NOJET directive which disables no report. Exits with
an error if it finds any.
"""

import fileinput
import os
import re
import subprocess
import sys
from dataclasses import dataclass
from dataclasses import field
from glob import glob

# A frame of a report starts with a corner, after a vertical bar for each enclosing frame, and ends with its location
# (`path:line`). The text of an error may also end with a `path:line` (e.g. a candidate of a `MethodError`), but it
# doesn't start with a corner.
LOCATION_PATTERN = re.compile(r"^\u2502*\u250c\s.*?(\S+):(\d+)\s*$")

read_lines: dict[str, list[str]] = {}
unused_lines: dict[str, list[str]] = {}
bad_paths: set[str] = set()
# The files of this package. Only their NOJET directives disable reports, so each package disables the reports of its
# own analysis in its own files, and only these are checked for unused NOJET directives.
local_paths: set[str] = set()


def _git_path(*arguments: str) -> str:
    # The physical path which git prints for the `arguments`, in the current directory.
    result = subprocess.run(["git", *arguments], check=True, capture_output=True, text=True)
    return os.path.realpath(result.stdout.strip())


# The live tree of the repository (its main checkout), and the copy of it in the current directory (see
# `package_paths.jl`). A compiled file serves every copy with the same files, but its methods name their files by the
# path of the copy that compiled it, so JET may report the files of another copy.
LIVE_DIRECTORY = os.path.dirname(_git_path("rev-parse", "--path-format=absolute", "--git-common-dir"))
CURRENT_DIRECTORY = _git_path("rev-parse", "--show-toplevel")
COPY_PATTERN = re.compile(
    rf"^{re.escape(LIVE_DIRECTORY)}(?:\.gates/[^/]+/{re.escape(os.path.basename(LIVE_DIRECTORY))})?/(.+)$"
)


def _normalized(path: str) -> str:
    # The same file may be reached through several paths (e.g. through a symbolic link), so it is keyed by its real
    # path. A file of another copy of the repository is keyed by the current copy's file with the same path within the
    # repository.
    real_path = os.path.realpath(path)
    copy_match = COPY_PATTERN.match(real_path)
    if copy_match is not None:
        own_path = os.path.join(CURRENT_DIRECTORY, copy_match.group(1))
        if os.path.isfile(own_path):
            real_path = os.path.realpath(own_path)
    return os.path.relpath(real_path)


def _load_file(path: str) -> bool:
    # Reads the lines of the file, once. Returns whether it could be read.
    if path in bad_paths:
        return False

    if path in read_lines:
        return True

    try:
        with open(path, encoding="utf-8") as file:
            file_lines = list(file.readlines())

        read_lines[path] = file_lines
        unused_lines[path] = file_lines.copy()
        return True

    except:
        bad_paths.add(path)
        return False


def _is_local(path: str) -> bool:
    # Whether a reported location is in a file of this package. Matching the name of the package's directory in the line
    # would also match other paths which contain it (e.g. `julia` in `~/.julia/`).
    return _normalized(path) in local_paths


def _is_disabled(path: str, line_number: str) -> bool:
    # Whether a NOJET directive disables the reports of the location. Marks the directive as used.
    path = _normalized(path)
    if not _load_file(path):
        return False

    line_index = int(line_number) - 1
    if line_index >= len(read_lines[path]):
        return True  # macro-expanded line beyond file end; skip
    unused_lines[path][line_index] = ""
    return path in local_paths and "NOJET" in read_lines[path][line_index]


@dataclass
class _Context:
    # The stack of locations of the current report, from the outermost call to the innermost.
    lines: list[str] = field(default_factory=list)
    is_disabled: list[bool] = field(default_factory=list)
    is_local: list[bool] = field(default_factory=list)


def _push_location(context: _Context, line: str, match: re.Match) -> None:
    # Add the location of the line to the context, at the depth given by its indentation.
    depth = len(line.split(" ")[0])
    while len(context.lines) >= depth:
        context.lines.pop()
        context.is_disabled.pop()
        context.is_local.pop()
    context.lines.append(line)
    context.is_disabled.append(_is_disabled(*match.groups()))
    context.is_local.append(_is_local(match.group(1)))


def _filter_reports(counts: dict[str, int]) -> None:
    # Prints the reports of the input which are in the files of this package and not disabled, and counts all of them.
    context = _Context()
    is_context_changed = False
    is_undefined = False
    for line in fileinput.input():
        if line.startswith("[toplevel-info]"):
            print(line[:-1])
            sys.stdout.flush()
            continue

        if line == "\n" or "[toplevel-info]" in line or "possible errors" in line:
            continue

        match = LOCATION_PATTERN.search(line)
        if match:
            is_undefined = False
            is_context_changed = True
            _push_location(context, line, match)
            continue

        if "UndefVarError" in line and "not defined" in line:
            print(line)
            is_undefined = True
            counts["undefined"] += 1

        if not is_undefined:
            if any(context.is_disabled):
                if is_context_changed:
                    counts["skipped"] += 1

            elif any(context.is_local):
                if is_context_changed:
                    counts["errors"] += 1
                    print("")
                    for context_line in context.lines:
                        print(context_line[:-1])
                print(line[:-1])

            elif is_context_changed:
                counts["non_local"] += 1

        is_context_changed = False


def _report_unused_directives(counts: dict[str, int]) -> None:
    # Prints each NOJET directive of this package which disabled no report, and counts them.
    for path in sorted(local_paths):
        for line_index, line_text in enumerate(unused_lines.get(path, [])):
            if "NOJET" in line_text:
                if counts["unused"] == 0:
                    print("")
                counts["unused"] += 1
                print(f"{path}:{line_index + 1}: Unused NOJET directive")


def _main() -> None:
    for path in glob("src/*.jl") + glob("test/*.jl"):
        local_path = _normalized(path)
        local_paths.add(local_path)
        _load_file(local_path)

    counts = {"errors": 0, "skipped": 0, "undefined": 0, "non_local": 0, "unused": 0}
    _filter_reports(counts)
    _report_unused_directives(counts)

    print("")
    parts = [f" {count} {name}" for name, count in counts.items() if count > 0]
    if parts:
        print("JET:" + ",".join(parts))
    else:
        print("JET: clean!")

    if counts["errors"] + counts["unused"] + counts["undefined"] > 0:
        sys.exit(1)


_main()
